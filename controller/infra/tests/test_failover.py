"""CP-08 failover on task stop.

- plan_failover: moto DynamoDB (placement + tenants tables) and the fake ECS from the CP-07 tests.
- failover_adopt: local HTTP servers standing in for the running worker tasks (adopt side of
  docs/interfaces/placement-controller.md).
- CDK: synth assertions, and runs of the failover workflow in moto's Step Functions interpreter
  with the Lambda steps swapped for Pass states.
"""

import copy
import json
import time
from collections import Counter

import pytest
from aws_cdk.assertions import Match, Template
from lambdas.placement import failover_adopt, plan_failover, policy

import control_plane.tenants_table as tenants_contract
from control_plane.placement_controller import (
    ADOPT_TIMEOUT_SECONDS,
    FAILOVER_ADOPT_FUNCTION_NAME,
    FAILOVER_CONCURRENCY,
    FAILOVER_ENABLED_CONTEXT,
    FAILOVER_STATE_MACHINE_NAME,
    FAILOVER_TARGETS,
    PLAN_FAILOVER_FUNCTION_NAME,
)
from tests import test_placement_controller as cdk_cp07
from tests import test_placement_lambdas as cp07

# Fixtures shared with the CP-07 tests.
tables = cp07.tables
worker = cp07.worker
sfn = cdk_cp07.sfn
stack_json = cdk_cp07.stack_json

A, B, C = cp07.A, cp07.B, cp07.C
DEAD = "10.0.0.9:8080"
NOW = cp07.NOW_MS
PLACEMENT, TENANTS = cp07.PLACEMENT, cp07.TENANTS


def test_statuses_match_cp02():
    assert set(plan_failover.NEEDS_OWNER) == {tenants_contract.ACTIVE, tenants_contract.SUSPENDED}


def test_targets_per_tenant_match_the_lambda_timeout():
    assert FAILOVER_TARGETS == 1 + policy.FAILOVER_FALLBACKS


def test_error_name_matches_workflow_retry():
    assert plan_failover.NoWorkerAvailable.__name__ == "NoWorkerAvailable"


# ---- policy ---------------------------------------------------------------------------------


def test_assign_orphans_spreads_over_tasks_counting_earlier_ones():
    load = Counter({A: 1})
    out = policy.assign_orphans([A, B], load, ["t-3", "t-1", "t-2"])
    assert [ranked[0] for ranked in out.values()] == [B, A, B]  # t-1, t-2, t-3
    assert out["t-1"] == [B, A]
    assert load[A] == 1  # the caller's counter is not changed


def test_assign_orphans_caps_fallbacks_and_handles_no_tasks():
    assert policy.assign_orphans([A, B, C], Counter(), ["t-1"], fallbacks=1) == {
        "t-1": [A, B]
    }
    assert policy.assign_orphans([], Counter(), ["t-1"]) == {}


# ---- plan_failover --------------------------------------------------------------------------


def _item(client, tenant, *, addr=None, until=None, epoch=3, status="ACTIVE"):
    item = {"tenant_id": {"S": tenant}}
    if epoch is not None:
        item["epoch"] = {"N": str(epoch)}
    if addr:
        item.update({"owner_task": {"S": f"task-{addr}"}, "owner_addr": {"S": addr},
                     "lease_until": {"N": str(until)}})
    client.put_item(TableName=PLACEMENT, Item=item)
    if status:
        client.put_item(TableName=TENANTS,
                        Item={"tenant_id": {"S": tenant}, "status": {"S": status}})


def _plan(passes=None):
    event = {"trigger": {"task_arn": "arn:aws:ecs:us-east-2:1:task/c/dead", "time": "t"}}
    if passes is not None:
        event["passes"] = passes
    return plan_failover.lambda_handler(event)


def test_expired_lease_of_a_stopped_task_is_adopted_on_the_least_loaded_task(tables):
    client, use = tables
    use(cp07.FakeEcs(cp07._ips(A, B)))
    _item(client, "t-live-a", addr=A, until=NOW + 10_000)
    _item(client, "t-orphan", addr=DEAD, until=NOW - 1, epoch=7)

    out = _plan()
    assert out["wait_seconds"] == 0
    assert out["adoptions"] == [{
        "tenant_id": "t-orphan", "from_epoch": 7, "from_addr": DEAD,
        "to_addr": B, "candidates": [A],
    }]
    assert out["load"] == {A: 1, B: 0}
    assert out["trigger"]["task_arn"].endswith("/dead")


def test_released_lease_after_a_clean_shutdown_is_adopted(tables):
    client, use = tables
    use(cp07.FakeEcs(cp07._ips(A)))
    _item(client, "t-released", epoch=4)  # release keeps only tenant_id + epoch

    (adoption,) = _plan()["adoptions"]
    assert adoption == {"tenant_id": "t-released", "from_epoch": 4, "from_addr": None,
                        "to_addr": A, "candidates": []}


def test_waits_for_leases_still_held_by_a_stopped_task(tables):
    client, use = tables
    use(cp07.FakeEcs(cp07._ips(A, B)))
    _item(client, "t-held", addr=DEAD, until=NOW + 25_500)
    _item(client, "t-orphan", addr=DEAD, until=NOW - 1)

    out = _plan()
    # The latest held lease runs out in 25.5 s, plus the 3 s skew margin.
    assert out["wait_seconds"] == 29
    assert out["passes"] == 1
    assert out["adoptions"] == []
    assert out["held_by_stopped"] == ["t-held"]


def test_gives_up_waiting_after_max_passes(tables):
    client, use = tables
    use(cp07.FakeEcs(cp07._ips(A)))
    _item(client, "t-held", addr=DEAD, until=NOW + 25_000)
    _item(client, "t-orphan", addr=DEAD, until=NOW - 1)

    out = _plan(passes=plan_failover.MAX_PASSES)
    assert out["wait_seconds"] == 0
    assert [a["tenant_id"] for a in out["adoptions"]] == ["t-orphan"]
    assert out["held_by_stopped"] == ["t-held"]


@pytest.mark.parametrize("status", ["PROVISIONING", "DELETING", "DELETED", None])
def test_tenants_owned_by_their_workflows_or_gone_are_left_alone(tables, status):
    client, use = tables
    use(cp07.FakeEcs(cp07._ips(A)))
    _item(client, "t-other", addr=DEAD, until=NOW - 1, status=status)
    _item(client, "t-other-held", addr=DEAD, until=NOW + 5_000, status=status)

    out = _plan()
    assert (out["adoptions"], out["held_by_stopped"], out["wait_seconds"]) == ([], [], 0)


def test_suspended_tenants_are_failed_over_too(tables):
    client, use = tables
    use(cp07.FakeEcs(cp07._ips(A)))
    _item(client, "t-suspended", addr=DEAD, until=NOW - 1, status="SUSPENDED")
    assert [a["tenant_id"] for a in _plan()["adoptions"]] == ["t-suspended"]


def test_never_acquired_tenant_is_left_to_provisioning(tables):
    client, use = tables
    use(cp07.FakeEcs(cp07._ips(A)))
    _item(client, "t-new", epoch=None)
    out = _plan()
    assert out["adoptions"] == []
    assert out["never_placed"] == ["t-new"]


def test_healthy_tenants_count_as_load_whatever_their_status(tables):
    client, use = tables
    use(cp07.FakeEcs(cp07._ips(A, B)))
    _item(client, "t-a1", addr=A, until=NOW + 10_000, status="PROVISIONING")
    _item(client, "t-a2", addr=A, until=NOW + 10_000)
    _item(client, "t-b1", addr=B, until=NOW + 10_000)
    for t in ("t-x", "t-y", "t-z"):
        _item(client, t, addr=DEAD, until=NOW - 1)

    out = _plan()
    assert out["load"] == {A: 2, B: 1}
    assert {a["tenant_id"]: a["to_addr"] for a in out["adoptions"]} == {
        "t-x": B, "t-y": A, "t-z": B,
    }


def test_lease_on_an_expired_running_task_is_also_orphaned(tables):
    # The task is running but lost its lease (missed renewals): someone must own the tenant.
    client, use = tables
    use(cp07.FakeEcs(cp07._ips(A, B)))
    _item(client, "t-lost", addr=A, until=NOW - 1)
    assert [a["tenant_id"] for a in _plan()["adoptions"]] == ["t-lost"]


def test_no_running_task_with_orphans_is_retryable(tables):
    client, use = tables
    use(cp07.FakeEcs([]))
    _item(client, "t-orphan", addr=DEAD, until=NOW - 1)
    with pytest.raises(plan_failover.NoWorkerAvailable):
        _plan()


def test_nothing_to_do_without_tasks_is_fine(tables):
    _, use = tables
    use(cp07.FakeEcs([]))
    out = _plan()
    assert (out["adoptions"], out["wait_seconds"]) == ([], 0)


@pytest.mark.parametrize("passes", [-1, "2", True])
def test_plan_rejects_bad_passes(tables, passes):
    _, use = tables
    use(cp07.FakeEcs(cp07._ips(A)))
    with pytest.raises(ValueError):
        _plan(passes=passes)


# ---- failover_adopt -------------------------------------------------------------------------

ADOPT = cp07.ADOPT  # /tenants/acme-corp/adopt
EPOCH = 4
WRONG = cp07.WRONG
FAIL = (500, {"error": {"code": "RESTORE_FAILED"}})
RESTORING = (503, {"error": {"code": "TENANT_UNAVAILABLE"}})


def _adopted(epoch=EPOCH + 1):
    return cp07._adopted(epoch)


def _adopt(to_addr, candidates=(), epoch=EPOCH):
    return failover_adopt.lambda_handler({
        "tenant_id": "acme-corp", "from_epoch": epoch, "from_addr": DEAD,
        "to_addr": to_addr, "candidates": list(candidates),
    })


def test_first_target_adopts_with_epoch_plus_one(worker):
    target = worker({ADOPT: _adopted()})
    spare = worker({ADOPT: _adopted()})

    out = _adopt(target.addr, [spare.addr])
    assert out["outcome"] == failover_adopt.ADOPTED
    assert out["epoch"] == EPOCH + 1
    assert out["to_addr"] == target.addr
    assert out["reconcile_more"] is False
    assert target.calls == [(ADOPT, {"from_epoch": EPOCH})]  # a normal adopt, never a drain
    assert spare.calls == []


def test_error_answer_moves_on_to_the_next_target(worker):
    broken = worker({ADOPT: FAIL})
    target = worker({ADOPT: _adopted()})

    out = _adopt(broken.addr, [target.addr])
    assert out["outcome"] == failover_adopt.ADOPTED
    assert out["to_addr"] == target.addr
    assert out["tried"] == [broken.addr, target.addr]
    assert "RESTORE_FAILED" in out["detail"]


def test_unplaced_when_every_target_fails(worker):
    broken = worker({ADOPT: FAIL})
    out = _adopt(broken.addr, [cp07._closed_port()])
    assert out["outcome"] == failover_adopt.UNPLACED
    assert out["reconcile_more"] is False


def test_wrong_owner_means_someone_else_took_it(worker):
    holder = worker({ADOPT: WRONG})
    spare = worker({ADOPT: _adopted()})

    out = _adopt(holder.addr, [spare.addr])
    assert out["outcome"] == failover_adopt.OWNER_CHANGED
    assert spare.calls == []  # never a second owner


def test_still_restoring_is_pending_then_reconciled_check_only(worker):
    state = {"answer": RESTORING}
    target = worker({ADOPT: lambda body: state["answer"]})
    spare = worker({ADOPT: _adopted()})

    pending = _adopt(target.addr, [spare.addr])
    assert pending["outcome"] == failover_adopt.ADOPT_PENDING
    assert pending["reconcile_more"] is True
    assert pending["candidates"] == [spare.addr]

    again = failover_adopt.lambda_handler(pending)
    assert again["outcome"] == failover_adopt.ADOPT_PENDING
    assert again["reconcile_attempts"] == 1

    state["answer"] = _adopted()
    done = failover_adopt.lambda_handler(again)
    assert done["outcome"] == failover_adopt.ADOPTED
    assert done["to_addr"] == target.addr
    assert done["reconcile_attempts"] == 2
    # After the first adopt, the restoring task is only probed check-only.
    assert [body for _, body in target.calls[1:]] == [
        {"from_epoch": EPOCH, "check_only": True}, {"from_epoch": EPOCH, "check_only": True},
    ]
    assert spare.calls == []


def test_reconcile_moves_on_when_the_restore_failed_and_released(worker):
    target = worker({ADOPT: lambda body: WRONG if body.get("check_only") else RESTORING})
    spare = worker({ADOPT: _adopted()})

    pending = _adopt(target.addr, [spare.addr])
    done = failover_adopt.lambda_handler(pending)
    assert done["outcome"] == failover_adopt.ADOPTED
    assert done["to_addr"] == spare.addr
    assert done["tried"] == [target.addr, spare.addr]
    assert spare.calls == [(ADOPT, {"from_epoch": EPOCH})]


def test_reconcile_without_candidates_left_is_unplaced(worker):
    target = worker({ADOPT: lambda body: WRONG if body.get("check_only") else RESTORING})
    done = failover_adopt.lambda_handler(_adopt(target.addr))
    assert done["outcome"] == failover_adopt.UNPLACED


def test_reconcile_stops_after_max_attempts(worker, monkeypatch):
    monkeypatch.setenv("RECONCILE_MAX_ATTEMPTS", "2")
    target = worker({ADOPT: RESTORING})
    out = _adopt(target.addr)
    for _ in range(2):
        out = failover_adopt.lambda_handler(out)
    assert out["outcome"] == failover_adopt.ADOPT_PENDING
    assert out["reconcile_more"] is False


@pytest.mark.parametrize(
    "change",
    [{"tenant_id": "../x"}, {"to_addr": "http://evil"}, {"candidates": ["a b:1"]},
     {"candidates": "10.0.0.1:8080"}, {"from_epoch": 0}, {"from_epoch": True}],
)
def test_adopt_rejects_bad_input(change):
    event = {"tenant_id": "acme-corp", "from_epoch": EPOCH, "from_addr": None,
             "to_addr": A, "candidates": [], **change}
    with pytest.raises(failover_adopt.InvalidInput):
        failover_adopt.lambda_handler(event)


# ---- review fixes: EPOCH_MISMATCH and a pending target that dies ---------------------------

MISMATCH = (409, {"error": {"code": "EPOCH_MISMATCH"}, "epoch": EPOCH + 1})


def test_epoch_mismatch_stops_without_trying_fallbacks_with_the_stale_epoch(worker):
    target = worker({ADOPT: MISMATCH})
    spare = worker({ADOPT: _adopted()})

    out = _adopt(target.addr, [spare.addr])
    assert out["outcome"] == failover_adopt.EPOCH_CHANGED
    assert out["reconcile_more"] is False
    assert spare.calls == []  # the workflow replans from a fresh read instead


def _dead_after_timeout(worker, monkeypatch):
    """A target whose adopt times out (it may have taken the lease), and which then dies."""
    monkeypatch.setenv("ADOPT_TIMEOUT_SECONDS", "0.2")
    target = worker({ADOPT: lambda body: (time.sleep(0.6), RESTORING)[1]})
    spare = worker({ADOPT: _adopted()})
    pending = _adopt(target.addr, [spare.addr])
    assert pending["outcome"] == failover_adopt.ADOPT_PENDING
    assert "no reply" in pending["detail"]
    target.server.shutdown()
    target.server.server_close()  # dead: connections are refused from now on
    return target, spare, pending


def test_dead_pending_target_with_an_expired_lease_falls_back(tables, worker, monkeypatch):
    # Regression: adopt timeout, then the target dies, then its lease expires. A dead task can
    # never answer WRONG_OWNER, so the placement table decides, and the fallback adopts.
    client, use = tables
    use(cp07.FakeEcs([]))
    target, spare, pending = _dead_after_timeout(worker, monkeypatch)
    _item(client, "acme-corp", addr=target.addr, until=NOW - 10_000, epoch=EPOCH)

    done = failover_adopt.lambda_handler(pending)
    assert done["outcome"] == failover_adopt.ADOPTED
    assert done["to_addr"] == spare.addr
    assert done["tried"] == [target.addr, spare.addr]
    assert spare.calls == [(ADOPT, {"from_epoch": EPOCH})]


def test_dead_pending_target_that_had_acquired_is_replanned(tables, worker, monkeypatch):
    # It took the lease (epoch + 1) before dying: the fallback refuses the stale epoch, and the
    # next round plans from the current one.
    client, use = tables
    use(cp07.FakeEcs([]))
    monkeypatch.setenv("ADOPT_TIMEOUT_SECONDS", "0.2")
    target = worker({ADOPT: lambda body: (time.sleep(0.6), RESTORING)[1]})
    spare = worker({ADOPT: MISMATCH})
    pending = _adopt(target.addr, [spare.addr])
    target.server.shutdown()
    target.server.server_close()
    _item(client, "acme-corp", addr=target.addr, until=NOW - 10_000, epoch=EPOCH + 1)

    done = failover_adopt.lambda_handler(pending)
    assert done["outcome"] == failover_adopt.EPOCH_CHANGED
    assert spare.calls == [(ADOPT, {"from_epoch": EPOCH})]


def test_unreachable_pending_target_with_a_live_lease_stays_pending(tables, worker,
                                                                    monkeypatch):
    client, use = tables
    use(cp07.FakeEcs([]))
    target, spare, pending = _dead_after_timeout(worker, monkeypatch)
    # Still inside the skew margin after expiry: not free yet.
    _item(client, "acme-corp", addr=target.addr, until=NOW - 1_000, epoch=EPOCH + 1)

    again = failover_adopt.lambda_handler(pending)
    assert again["outcome"] == failover_adopt.ADOPT_PENDING
    assert again["reconcile_more"] is True
    assert spare.calls == []


def test_unreachable_pending_target_while_another_task_holds_it(tables, worker, monkeypatch):
    client, use = tables
    use(cp07.FakeEcs([]))
    target, spare, pending = _dead_after_timeout(worker, monkeypatch)
    _item(client, "acme-corp", addr=B, until=NOW + 20_000, epoch=EPOCH + 2)

    done = failover_adopt.lambda_handler(pending)
    assert done["outcome"] == failover_adopt.OWNER_CHANGED
    assert spare.calls == []


def test_plan_stops_adopting_after_max_rounds(tables):
    client, use = tables
    use(cp07.FakeEcs(cp07._ips(A)))
    _item(client, "t-orphan", addr=DEAD, until=NOW - 1)
    last = [{"tenant_id": "t-orphan", "outcome": "unplaced"}]

    out = plan_failover.lambda_handler({"rounds": plan_failover.MAX_ROUNDS, "results": last})
    assert out["adoptions"] == []
    assert out["still_orphaned"] == ["t-orphan"]
    assert out["last_results"] == last


def test_plan_counts_rounds_of_adoptions(tables):
    client, use = tables
    use(cp07.FakeEcs(cp07._ips(A)))
    _item(client, "t-orphan", addr=DEAD, until=NOW - 1)
    assert plan_failover.lambda_handler({"rounds": 1})["rounds"] == 2


def test_plan_replans_an_epoch_mismatch_from_the_current_epoch(tables):
    # The round before hit EPOCH_MISMATCH: the next plan reads the newer epoch.
    client, use = tables
    use(cp07.FakeEcs(cp07._ips(A)))
    _item(client, "t-moved", epoch=9)  # free again at a newer epoch
    out = plan_failover.lambda_handler(
        {"rounds": 1, "results": [{"tenant_id": "t-moved", "outcome": "epoch_changed"}]}
    )
    assert [(a["tenant_id"], a["from_epoch"]) for a in out["adoptions"]] == [("t-moved", 9)]


def test_failover_adopt_may_only_read_one_placement_item(stack_json):
    statements = cdk_cp07._policy_statements(stack_json, "PlacementControllerFailoverAdopt")
    dynamo = [s for s in statements if any(a.startswith("dynamodb:")
                                           for a in cdk_cp07._actions(s))]
    assert [cdk_cp07._actions(s) for s in dynamo] == [["dynamodb:GetItem"]]
    fn = cdk_cp07._function(stack_json, FAILOVER_ADOPT_FUNCTION_NAME)
    assert "PLACEMENT_TABLE_NAME" in fn["Environment"]["Variables"]


# ---- CDK ------------------------------------------------------------------------------------


def test_plan_failover_runs_outside_the_vpc(stack_json):
    fn = cdk_cp07._function(stack_json, PLAN_FAILOVER_FUNCTION_NAME)
    assert fn["Handler"] == "placement.plan_failover.lambda_handler"
    assert "VpcConfig" not in fn  # needs the ECS API
    assert set(fn["Environment"]["Variables"]) == {
        "PLACEMENT_TABLE_NAME", "TENANTS_TABLE_NAME", "WORKER_CLUSTER_NAME",
        "WORKER_SERVICE_NAME", "WORKER_PORT",
    }


def test_failover_adopt_runs_inside_the_worker_vpc(stack_json):
    fn = cdk_cp07._function(stack_json, FAILOVER_ADOPT_FUNCTION_NAME)
    assert fn["Handler"] == "placement.failover_adopt.lambda_handler"
    assert fn["VpcConfig"]["SubnetIds"]
    assert fn["Timeout"] == FAILOVER_TARGETS * ADOPT_TIMEOUT_SECONDS + 30
    assert fn["Timeout"] <= 900


def test_failover_adopt_security_group_only_reaches_worker_port(stack_json):
    Template.from_json(stack_json).has_resource_properties(
        "AWS::EC2::SecurityGroup",
        {
            "GroupDescription": Match.string_like_regexp("failover_adopt"),
            "SecurityGroupEgress": [
                Match.object_like({"FromPort": 8080, "ToPort": 8080, "IpProtocol": "tcp"}),
                # DynamoDB through the gateway endpoint (no NAT in the worker VPC).
                Match.object_like({"FromPort": 443, "ToPort": 443, "IpProtocol": "tcp"}),
            ],
        },
    )


def _stop_rule(stack_json):
    (rule,) = [r["Properties"]
               for r in cdk_cp07._resources(stack_json, "AWS::Events::Rule").values()
               if "EventPattern" in r["Properties"]]
    return rule


def test_rule_fires_on_worker_task_stopped_and_is_off_by_default(stack_json):
    rule = _stop_rule(stack_json)
    assert rule["State"] == "DISABLED"
    pattern = rule["EventPattern"]
    assert pattern["source"] == ["aws.ecs"]
    assert pattern["detail-type"] == ["ECS Task State Change"]
    assert pattern["detail"]["lastStatus"] == ["STOPPED"]
    assert "clusterArn" in pattern["detail"]
    assert "group" in pattern["detail"]  # only tasks of the worker service
    target_input = rule["Targets"][0]["InputTransformer"]
    assert set(target_input["InputPathsMap"].values()) == {"$.detail.taskArn", "$.time"}


def test_rule_can_be_turned_on_with_context():
    rule = _stop_rule(cdk_cp07._synth({FAILOVER_ENABLED_CONTEXT: "true"}))
    assert rule["State"] == "ENABLED"


def test_failover_state_machine(stack_json):
    Template.from_json(stack_json).has_resource_properties(
        "AWS::StepFunctions::StateMachine",
        {"StateMachineName": FAILOVER_STATE_MACHINE_NAME,
         "TracingConfiguration": {"Enabled": True}},
    )


@pytest.fixture(scope="module")
def definition(stack_json) -> dict:
    machines = cdk_cp07._resources(stack_json, "AWS::StepFunctions::StateMachine")
    (props,) = [r["Properties"] for r in machines.values()
                if r["Properties"]["StateMachineName"] == FAILOVER_STATE_MACHINE_NAME]
    return json.loads(cdk_cp07._resolve(props["DefinitionString"]))


def test_definition_waits_for_leases_then_plans_again(definition):
    states = definition["States"]
    assert definition["StartAt"] == "PlanFailover"
    (retry,) = [r for r in states["PlanFailover"]["Retry"]
                if r["ErrorEquals"] == ["NoWorkerAvailable"]]
    assert retry["MaxAttempts"] >= 5
    choice = states["LeasesExpired"]
    assert choice["Choices"][0] == {"Variable": "$.wait_seconds", "NumericGreaterThan": 0,
                                    "Next": "WaitForLeases"}
    assert states["WaitForLeases"]["SecondsPath"] == "$.wait_seconds"
    assert states["WaitForLeases"]["Next"] == "PlanFailover"
    assert choice["Default"] == "AdoptEach"
    # Every round of adoptions is followed by a fresh plan (re-reads placement, replans
    # EPOCH_MISMATCH and unplaced tenants); plan_failover caps the rounds.
    assert states["AdoptEach"]["Next"] == "PlanFailover"


def test_definition_adopts_a_few_at_a_time_and_reconciles(definition):
    adopt_each = definition["States"]["AdoptEach"]
    assert adopt_each["MaxConcurrency"] == FAILOVER_CONCURRENCY
    assert adopt_each["ItemsPath"] == "$.adoptions"
    processor = adopt_each["ItemProcessor"]["States"]
    (rule,) = processor["AdoptSettled"]["Choices"]
    assert rule == {"Variable": "$.reconcile_more", "BooleanEquals": True,
                    "Next": "WaitToReconcileAdopt"}
    assert processor["WaitToReconcileAdopt"]["Next"] == "ReconcileAdopt"
    assert processor["ReconcileAdopt"]["Next"] == "AdoptSettled"


def _patched(definition, plan):
    """PlanFailover returns `plan` first, and nothing to do once a round has run."""
    d = copy.deepcopy(definition)
    states = d["States"]
    after = states["PlanFailover"]["Next"]
    states["PlanFailover"] = {
        "Type": "Choice",
        "Choices": [{"Variable": "$.results", "IsPresent": True, "Next": "PlanAgain"}],
        "Default": "PlanFirst",
    }
    states["PlanFirst"] = {"Type": "Pass", "Result": plan, "Next": after}
    states["PlanAgain"] = {
        "Type": "Pass",
        "Parameters": {"wait_seconds": 0, "adoptions": [], "last_results.$": "$.results"},
        "Next": after,
    }
    processor = states["AdoptEach"]["ItemProcessor"]["States"]
    processor["AdoptTenant"] = {
        "Type": "Pass",
        "Parameters": {"tenant_id.$": "$.tenant_id", "to_addr.$": "$.to_addr",
                       "outcome": "adopted", "reconcile_more": False},
        "Next": processor["AdoptTenant"]["Next"],
    }
    return d


ADOPTIONS = [
    {"tenant_id": "t-1", "from_epoch": 3, "from_addr": DEAD, "to_addr": A, "candidates": [B]},
    {"tenant_id": "t-2", "from_epoch": 5, "from_addr": DEAD, "to_addr": B, "candidates": [A]},
]


def test_run_adopts_each_orphan(sfn, definition):
    plan = {"wait_seconds": 0, "adoptions": ADOPTIONS}
    result = cdk_cp07._run(sfn, _patched(definition, plan))
    assert result["status"] == "SUCCEEDED"
    # The run ends with the next round's plan, which reports the round it followed.
    out = json.loads(result["output"])
    assert out["adoptions"] == []
    assert sorted(out["last_results"], key=lambda r: r["tenant_id"]) == [
        {"tenant_id": "t-1", "to_addr": A, "outcome": "adopted", "reconcile_more": False},
        {"tenant_id": "t-2", "to_addr": B, "outcome": "adopted", "reconcile_more": False},
    ]


def test_run_with_nothing_orphaned_adopts_nothing(sfn, definition):
    result = cdk_cp07._run(sfn, _patched(definition, {"wait_seconds": 0, "adoptions": []}))
    assert result["status"] == "SUCCEEDED"
    assert "last_results" not in json.loads(result["output"])
