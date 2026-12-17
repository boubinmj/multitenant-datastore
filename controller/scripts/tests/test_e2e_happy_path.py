"""The end-to-end script's decisions, against fakes of the admin API, the data API and AWS."""

import e2e_happy_path as e2e
import pytest
from mtds.errors import ForbiddenError


class FakeWorld:
    """Tenant status, an edge that refuses non-ACTIVE tenants, and the workflow runs."""

    def __init__(self, *, provision_fails=None, delete_error=None, suspend_ignored=False,
                 existing=None, not_provisioned_calls=()):
        self.status = existing
        # Data calls (1-based) that the gateway refuses: usage plan not on that host yet.
        self.not_provisioned_calls = set(not_provisioned_calls)
        self.data_calls = 0
        self.quota = {"requests_per_day": 100000}
        self.calls = []
        self.rows = []
        self.provision_fails = provision_fails
        self.delete_error = delete_error
        self.suspend_ignored = suspend_ignored
        self.users = set()
        self.deleted_users = []


class FakeAdmin:
    def __init__(self, world):
        self.w = world

    def call(self, method, path="", body=None):
        w = self.w
        w.calls.append((method, path))
        tenant = {"tenant_id": "e2e-t", "status": w.status, "owner_task": "w-1/abc",
                  "quota": w.quota}
        if method == "POST" and path == "":
            quota = {"requests_per_day": 100000, **(body.get("quota") or {})}
            if w.status is not None:
                # CP-04: a replay (still PROVISIONING, same quota) gets 202 with the existing row.
                if w.status == "PROVISIONING" and quota == w.quota:
                    return 202, {"tenant": tenant}
                return 409, {"error": {"code": "TENANT_EXISTS"}}
            w.quota = quota
            w.status = "PROVISIONING" if w.provision_fails else "ACTIVE"
            return 202, {"tenant": {**tenant, "status": "PROVISIONING", "quota": quota}}
        if method == "GET":
            if w.status is None:
                return 404, {"error": {"code": "TENANT_NOT_FOUND"}}
            return 200, {"tenant": {**tenant, "status": w.status}}
        if path.endswith("/suspend"):
            w.status = "SUSPENDED"
            return 200, {"tenant": {**tenant, "status": "SUSPENDED"}}
        if path.endswith("/resume"):
            w.status = "ACTIVE"
            return 200, {"tenant": {**tenant, "status": "ACTIVE"}}
        if method == "DELETE":
            w.status = "DELETING" if w.delete_error else "DELETED"
            return 202, {"tenant": {**tenant, "status": "DELETING"}}
        raise AssertionError((method, path))


class FakeDb:
    def __init__(self, world):
        self.w = world

    def _check(self):
        self.w.data_calls += 1
        if self.w.data_calls in self.w.not_provisioned_calls:
            raise ForbiddenError(403, "TENANT_NOT_PROVISIONED", "Tenant has no usage plan yet")
        if self.w.status != "ACTIVE" and not (
            self.w.suspend_ignored and self.w.status == "SUSPENDED"
        ):
            raise ForbiddenError(403, "FORBIDDEN", "tenant not active")

    def execute(self, sql, params=None):
        self._check()
        if sql.startswith("INSERT"):
            self.w.rows.append(list(params))
        return {"rowcount": 1}

    def query(self, sql, params=None):
        self._check()
        return {"rows": self.w.rows}


class FakeAws:
    def __init__(self, world, missing=(), rules=("DISABLED",)):
        self.w = world
        self.missing = list(missing)
        self.rules = rules

    def missing_parameters(self, names):
        return self.missing

    def parameter(self, name):
        return name.rsplit("/", 1)[-1]

    def stack_outputs(self, stack):
        return {"ApiUrl": "https://api/dev/", "UserPoolId": "pool", "SdkClientId": "c"}

    def running_workers(self, cluster, service):
        return 2

    def state_machine_arn(self, name):
        return f"arn:sm:{name}"

    def rule_states(self, arn):
        if isinstance(self.rules, Exception):
            raise self.rules
        return list(self.rules)

    def executions(self, sm, prefix):
        if sm == e2e.PROVISION_SM and self.w.provision_fails:
            return [{"name": prefix + "x", "status": "FAILED",
                     "error": self.w.provision_fails, "cause": "boom"}]
        if sm == e2e.DELETE_SM and self.w.delete_error:
            return [{"name": prefix + "x", "status": "FAILED",
                     "error": self.w.delete_error, "cause": "405"}]
        return [{"name": prefix + "x", "status": "RUNNING"}]

    def run_to_end(self, sm, payload, timeout):
        assert payload == {"dry_run": True}
        return {"status": "SUCCEEDED", "output": '{"plan": {"moves": [], "load": {"a": 1}}}'}

    def create_tenant_user(self, pool, email, password, tenant):
        self.w.users.add(email)

    def delete_user(self, pool, email):
        self.w.deleted_users.append(email)


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t

    def sleep(self, s):
        self.t += s


def _path(world, **kw):
    clock = Clock()
    return e2e.HappyPath(
        aws=FakeAws(world),
        admin=FakeAdmin(world),
        data_client=lambda u, p: FakeDb(world),
        tenant="e2e-t",
        pool_id="pool",
        sleep=clock.sleep,
        clock=clock,
        out=lambda *_: None,
        **kw,
    )


def _outcomes(results):
    return {r.step.split(" ")[0]: r.outcome for r in results}


def test_happy_path_passes_and_cleans_up():
    world = FakeWorld()
    results = _path(world).run(rebalance_dry_run=True)
    assert _outcomes(results) == {k: "PASS" for k in ("1.", "2.", "3.", "4.", "5.", "6.", "7.")}
    assert world.rows == [[1]]
    assert world.deleted_users == ["e2e+e2e-t@example.com"]
    assert e2e.summary(results, out=lambda *_: None) == 0


def test_delete_blocked_on_worker_endpoint_is_not_a_failure():
    world = FakeWorld(delete_error="WorkerDeleteUnsupported")
    results = _path(world).run()
    outcomes = _outcomes(results)
    assert outcomes["7."] == "BLOCKED"
    assert "DELETE /tenants/{id}" in results[-1].detail
    assert e2e.summary(results, out=lambda *_: None) == 0
    assert world.deleted_users  # the Cognito user is still removed


def test_other_delete_failure_fails():
    world = FakeWorld(delete_error="WorkerUnavailable")
    results = _path(world).run()
    assert _outcomes(results)["7."] == "FAIL"
    assert e2e.summary(results, out=lambda *_: None) == 1


def test_failed_provision_skips_the_tenant_steps():
    world = FakeWorld(provision_fails="NoWorkerAvailable")
    results = _path(world).run(keep=True)
    outcomes = _outcomes(results)
    assert outcomes["1."] == "FAIL"
    assert "NoWorkerAvailable" in results[0].detail
    assert [r.outcome for r in results[1:5]] == ["SKIP"] * 4
    assert outcomes["7."] == "SKIP"


def test_usage_plan_403_after_the_first_success_is_retried():
    # Seen in dev: CREATE passed, the INSERT right after got 403 TENANT_NOT_PROVISIONED.
    world = FakeWorld(not_provisioned_calls={2, 3, 5})
    results = _path(world).run(rebalance_dry_run=True)
    assert _outcomes(results)["3."] == "PASS"
    assert world.rows == [[1]]  # the refused INSERT never ran, the retry inserted once


def test_usage_plan_403_does_not_count_as_suspended():
    world = FakeWorld(suspend_ignored=True, not_provisioned_calls={4})
    results = _path(world).run(keep=True)
    assert _outcomes(results)["4."] == "FAIL"


def test_usage_plan_that_never_arrives_fails_after_the_timeout():
    world = FakeWorld(not_provisioned_calls=set(range(2, 10_000)))
    results = _path(world).run(keep=True)
    assert _outcomes(results)["3."] == "FAIL"
    assert "usage plan" in results[2].detail


def test_suspend_that_never_reaches_the_edge_times_out():
    world = FakeWorld(suspend_ignored=True)
    results = _path(world).run(keep=True)
    outcomes = _outcomes(results)
    assert outcomes["4."] == "FAIL"
    assert "403" in results[3].detail
    assert outcomes["5."] == "SKIP"


def test_keep_leaves_tenant_and_user():
    world = FakeWorld()
    _path(world).run(keep=True)
    assert world.status == "ACTIVE"
    assert world.deleted_users == []


@pytest.mark.parametrize("missing,expected", [((), "PASS"), (["/mtdb/dev/x"], "FAIL")])
def test_preflight_checks_ssm_parameters(missing, expected):
    world = FakeWorld()
    edge, results = e2e.preflight(FakeAws(world, missing=missing), out=lambda *_: None)
    assert edge["ApiUrl"] == "https://api/dev/"
    assert results[0].outcome == expected
    assert [r.outcome for r in results[-2:]] == ["PASS", "PASS"]


@pytest.mark.parametrize(
    "rules,why",
    [
        (("ENABLED",), "ENABLED"),
        (("DISABLED", "ENABLED"), "ENABLED"),
        (RuntimeError("AccessDenied"), "could not read"),
        ((), "can't verify"),
    ],
)
def test_preflight_fails_unless_automation_is_verifiably_off(rules, why):
    _, results = e2e.preflight(FakeAws(FakeWorld(), rules=rules), out=lambda *_: None)
    switches = results[-2:]
    assert [r.outcome for r in switches] == ["FAIL", "FAIL"]
    assert all(why in r.detail for r in switches)
    assert e2e.summary(results, out=lambda *_: None) == 1


def test_existing_tenant_is_never_deleted():
    # --tenant names a tenant that already exists: the run must not create, touch or delete it.
    world = FakeWorld(existing="ACTIVE")
    results = _path(world).run()
    outcomes = _outcomes(results)
    assert outcomes["1."] == "FAIL"
    assert "already exists" in results[0].detail
    assert outcomes["7."] == "SKIP"
    assert not [c for c in world.calls if c[0] in ("POST", "DELETE")]
    assert world.status == "ACTIVE"


def test_create_conflict_sends_no_delete():
    # The tenant appears between the check and the create (409 TENANT_EXISTS).
    world = FakeWorld()
    path = _path(world)
    real_call = path.admin.call

    def racing(method, path_="", body=None):
        if method == "POST" and path_ == "":
            world.status = "ACTIVE"
        return real_call(method, path_, body)

    path.admin.call = racing
    results = path.run()
    assert _outcomes(results)["1."] == "FAIL"
    assert "409" in results[0].detail
    assert ("DELETE", "/e2e-t") not in world.calls
    assert _outcomes(results)["7."] == "SKIP"


def test_failed_provision_of_own_tenant_is_still_torn_down():
    world = FakeWorld(provision_fails="NoWorkerAvailable")
    path = _path(world)
    path.run()
    assert path.created
    assert ("DELETE", "/e2e-t") in world.calls


def _race(world, path, other_quota):
    """Another run creates the tenant between this run's GET (404) and its POST."""
    real_call = path.admin.call

    def racing(method, path_="", body=None):
        if method == "POST" and path_ == "" and world.status is None:
            world.status, world.quota = "PROVISIONING", other_quota
        return real_call(method, path_, body)

    path.admin.call = racing


def test_other_runs_create_in_progress_is_never_torn_down():
    # Both runs saw 404. The other run's create is still PROVISIONING: with the same quota the API
    # would answer this run 202 (a replay), but each run asks for its own quota, so it gets 409.
    world = FakeWorld()
    path = _path(world)
    _race(world, path, {"requests_per_day": 100000 + 424242})
    results = path.run()
    assert not path.created
    assert _outcomes(results)["1."] == "FAIL"
    assert ("DELETE", "/e2e-t") not in world.calls
    assert _outcomes(results)["7."] == "SKIP"


def test_replayed_202_for_another_runs_create_is_not_ownership():
    # Even if the API answers 202 to a replay of someone else's create (same quota, e.g. a run
    # that didn't use a token), the quota in the answer isn't this run's: no teardown.
    world = FakeWorld()
    path = _path(world)
    _race(world, path, {"requests_per_day": 100000})
    real = path.admin.call

    def replay(method, path_="", body=None):
        if method == "POST" and path_ == "":
            body = {"tenant_id": "e2e-t"}  # the other run's body: default quota
        return real(method, path_, body)

    path.admin.call = replay
    results = path.run()
    assert not path.created
    assert "not this run's" in results[0].detail
    assert ("DELETE", "/e2e-t") not in world.calls


def test_own_create_carries_the_run_token():
    world = FakeWorld()
    path = _path(world)
    path.run(keep=True)
    assert path.created
    assert world.quota == {"requests_per_day": path.requests_per_day}
    assert 100001 <= path.requests_per_day <= 1099999
