#!/usr/bin/env python3
"""End-to-end happy path against the deployed dev stacks (us-east-2).

    provision -> SQL through the edge -> suspend -> resume -> (rebalance dry run) -> delete

Each step prints PASS, FAIL, BLOCKED (a known gap: the worker endpoint it needs is not built
yet) or SKIP. The exit code is 1 if any step FAILED, else 0, so BLOCKED alone is not a failure.
Runbook: docs/e2e-runbook.md.

Run from the repo root, with the venv active and AWS credentials for the team account:

    export MTDS_ADMIN_USERNAME=admin@example.com MTDS_ADMIN_PASSWORD=...
    python controller/scripts/e2e_happy_path.py                 # new tenant e2e-<timestamp>
    python controller/scripts/e2e_happy_path.py --rebalance-dry-run --keep

Options:
    --tenant ID           tenant id to create (ids are never reused, so pick a new one each run)
    --keep                keep the tenant and its Cognito user (skips delete and cleanup)
    --rebalance-dry-run   also start mtdb-dev-placement-rebalance with {"dry_run": true}
    --timeout SECONDS     per-step wait for workflows and caches (default 300)

What it needs: the admin user (Cognito group `admin`) above, and permission to call
cognito-idp Admin* on the user pool, cloudformation:DescribeStacks, ssm:GetParameter,
ecs:DescribeServices, events:ListRuleNamesByTarget/DescribeRule, and states:List/Describe/
StartExecution. It creates one tenant user `e2e+<tenant>@example.com` and deletes it at the end.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "sdk"))

from mtds import Client  # noqa: E402
from mtds.errors import ForbiddenError, MtdsError  # noqa: E402

REGION = "us-east-2"
EDGE_STACK = "EdgeStack"
WORKER_STACK = "WorkerClusterStack"
PROVISION_SM = "mtdb-dev-provision-tenant"
DELETE_SM = "mtdb-dev-delete-tenant"
REBALANCE_SM = "mtdb-dev-placement-rebalance"
FAILOVER_SM = "mtdb-dev-placement-failover"

# Published by the worker cluster stack and the control plane stack. The control plane reads the
# first five at deploy time, the edge reads the last one.
REQUIRED_PARAMETERS = (
    "/mtdb/dev/worker-cluster/vpc-id",
    "/mtdb/dev/worker-cluster/private-subnet-id",
    "/mtdb/dev/worker-cluster/cluster-name",
    "/mtdb/dev/worker-cluster/service-name",
    "/mtdb/dev/worker-cluster/tenant-bucket-name",
    "/mtdb/dev/control-plane/tenant-api-lambda-arn",
)

# Errors from a delete run that mean "the workers have no DELETE /tenants/{id} yet"
# (controller/infra/lambdas/delete/release_tenant.py), not a bug in this run.
DELETE_BLOCKED_ERRORS = ("WorkerDeleteUnsupported",)

# 403 from API Gateway when the tenant's API key is not (yet) in a usage plan on this host.
NOT_PROVISIONED = "TENANT_NOT_PROVISIONED"

PASS, FAIL, BLOCKED, SKIP = "PASS", "FAIL", "BLOCKED", "SKIP"


class StepFailed(Exception):
    pass


class StepBlocked(Exception):
    pass


# ---------------------------------------------------------------------------------------------
# AWS and HTTP access (thin, replaced by fakes in the tests)
# ---------------------------------------------------------------------------------------------


class Aws:
    def __init__(self, region: str = REGION):
        import boto3

        self.session = boto3.session.Session(region_name=region)
        self._c: dict[str, Any] = {}

    def _client(self, name: str):
        if name not in self._c:
            self._c[name] = self.session.client(name)
        return self._c[name]

    def account(self) -> str:
        return self._client("sts").get_caller_identity()["Account"]

    def missing_parameters(self, names) -> list[str]:
        resp = self._client("ssm").get_parameters(Names=list(names))
        return sorted(resp.get("InvalidParameters", []))

    def parameter(self, name: str) -> str:
        return self._client("ssm").get_parameter(Name=name)["Parameter"]["Value"]

    def stack_outputs(self, stack: str) -> dict[str, str]:
        try:
            stacks = self._client("cloudformation").describe_stacks(StackName=stack)["Stacks"]
        except Exception as e:  # noqa: BLE001 - missing stack is a ValidationError
            raise StepFailed(f"stack {stack} not found: {e}") from None
        return {o["OutputKey"]: o["OutputValue"] for o in stacks[0].get("Outputs", [])}

    def running_workers(self, cluster: str, service: str) -> int:
        svc = self._client("ecs").describe_services(cluster=cluster, services=[service])
        services = svc.get("services", [])
        return services[0]["runningCount"] if services else 0

    def rule_states(self, target_arn: str) -> list[str]:
        events = self._client("events")
        names = events.list_rule_names_by_target(TargetArn=target_arn).get("RuleNames", [])
        return [events.describe_rule(Name=n)["State"] for n in names]

    def state_machine_arn(self, name: str) -> str:
        return f"arn:aws:states:{REGION}:{self.account()}:stateMachine:{name}"

    def executions(self, sm_name: str, prefix: str) -> list[dict]:
        """Executions whose name starts with `prefix`, newest first, with error/cause if failed."""
        sfn = self._client("stepfunctions")
        arn = self.state_machine_arn(sm_name)
        found = []
        for page in sfn.get_paginator("list_executions").paginate(stateMachineArn=arn):
            for ex in page["executions"]:
                if ex["name"].startswith(prefix):
                    found.append(ex)
        found.sort(key=lambda ex: ex["startDate"], reverse=True)
        out = []
        for ex in found:
            item = {"name": ex["name"], "status": ex["status"]}
            if ex["status"] in ("FAILED", "TIMED_OUT", "ABORTED"):
                d = sfn.describe_execution(executionArn=ex["executionArn"])
                item["error"] = d.get("error", "")
                item["cause"] = d.get("cause", "")
            out.append(item)
        return out

    def run_to_end(self, sm_name: str, payload: dict, timeout: float) -> dict:
        sfn = self._client("stepfunctions")
        arn = sfn.start_execution(
            stateMachineArn=self.state_machine_arn(sm_name), input=json.dumps(payload)
        )["executionArn"]
        deadline = time.time() + timeout
        while time.time() < deadline:
            d = sfn.describe_execution(executionArn=arn)
            if d["status"] != "RUNNING":
                return d
            time.sleep(3)
        return {"status": "RUNNING", "executionArn": arn}

    def create_tenant_user(self, pool_id: str, email: str, password: str, tenant: str) -> None:
        idp = self._client("cognito-idp")
        idp.admin_create_user(
            UserPoolId=pool_id,
            Username=email,
            MessageAction="SUPPRESS",
            UserAttributes=[
                {"Name": "email", "Value": email},
                {"Name": "email_verified", "Value": "true"},
                {"Name": "custom:tenant_id", "Value": tenant},
            ],
        )
        idp.admin_set_user_password(
            UserPoolId=pool_id, Username=email, Password=password, Permanent=True
        )
        idp.admin_add_user_to_group(UserPoolId=pool_id, Username=email, GroupName="tenant_user")

    def delete_user(self, pool_id: str, email: str) -> None:
        self._client("cognito-idp").admin_delete_user(UserPoolId=pool_id, Username=email)


def _urllib_transport(method, url, headers, body, timeout):
    req = urllib.request.Request(url, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as err:
        return err.code, err.read()


class AdminApi:
    """The admin routes of the edge API (CP-04 behind API Gateway), as the admin user."""

    def __init__(self, api_url: str, token: str, transport=_urllib_transport):
        self.base = api_url.rstrip("/") + "/v1/admin/tenants"
        self.token = token
        self.transport = transport

    def call(self, method: str, path: str = "", body: dict | None = None) -> tuple[int, dict]:
        headers = {"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"}
        data = json.dumps(body).encode() if body is not None else None
        status, raw = self.transport(method, self.base + path, headers, data, 30)
        try:
            return status, json.loads(raw or b"{}")
        except ValueError:
            return status, {"raw": raw[:300].decode(errors="replace")}


# ---------------------------------------------------------------------------------------------
# The run
# ---------------------------------------------------------------------------------------------


@dataclass
class Result:
    step: str
    outcome: str
    detail: str = ""


@dataclass
class HappyPath:
    aws: Any
    admin: Any  # AdminApi
    data_client: Callable[[str, str], Any]  # (username, password) -> mtds.Client-like
    tenant: str
    pool_id: str
    timeout: float = 300.0
    poll: float = 5.0
    sleep: Callable[[float], None] = time.sleep
    clock: Callable[[], float] = time.time
    out: Callable[[str], None] = print
    results: list[Result] = field(default_factory=list)
    db: Any = None
    user_email: str = ""
    # True only once this run's own create was accepted. Teardown (delete) never runs otherwise,
    # so a --tenant that names someone else's tenant is never deleted.
    created: bool = False
    # Proof of ownership. The API answers 202 also to a replayed create (tenant still
    # PROVISIONING, same quota), so a bare 202 doesn't prove this run created the tenant. Each
    # run asks for its own requests_per_day: the API treats a create with a different quota as a
    # new request and answers 409 TENANT_EXISTS, so a 202 whose quota carries this run's value
    # can only be this run's own row.
    run_token: int = field(default_factory=lambda: 1 + secrets.randbelow(999_999))

    @property
    def requests_per_day(self) -> int:
        # Default 100000 (CP-04), plus this run's token: the same order of magnitude.
        return 100_000 + self.run_token

    # ---- helpers --------------------------------------------------------------------------

    def _wait(self, what: str, check: Callable[[], Any], timeout: float | None = None):
        """Call `check` until it returns something truthy; StepFailed after the timeout."""
        deadline = self.clock() + (timeout or self.timeout)
        last = None
        while True:
            last = check()
            if last:
                return last
            if self.clock() >= deadline:
                raise StepFailed(f"timed out waiting for {what}")
            self.sleep(self.poll)

    def _tenant(self) -> dict:
        status, body = self.admin.call("GET", f"/{self.tenant}")
        if status != 200:
            raise StepFailed(f"GET tenant answered {status}: {body}")
        return body["tenant"]

    def _run(self, name: str, fn: Callable[[], str]) -> bool:
        self.out(f"--> {name}")
        try:
            detail = fn() or ""
            res = Result(name, PASS, detail)
        except StepBlocked as e:
            res = Result(name, BLOCKED, str(e))
        except StepFailed as e:
            res = Result(name, FAIL, str(e))
        except MtdsError as e:
            res = Result(name, FAIL, f"unexpected API error: {e}")
        self.results.append(res)
        self.out(f"    {res.outcome}: {res.detail}" if res.detail else f"    {res.outcome}")
        return res.outcome == PASS

    def skip(self, name: str, why: str) -> None:
        self.results.append(Result(name, SKIP, why))
        self.out(f"--> {name}\n    SKIP: {why}")

    # ---- steps ------------------------------------------------------------------------------

    def provision(self) -> str:
        # The API answers 202 also to a repeated create of a PROVISIONING tenant, so check first
        # that the tenant is new: this run must only ever tear down a tenant it created.
        status, body = self.admin.call("GET", f"/{self.tenant}")
        if status != 404:
            raise StepFailed(
                f"tenant {self.tenant} already exists or can't be checked (GET answered {status}); "
                "pick a new --tenant"
            )
        quota = {"requests_per_day": self.requests_per_day}
        status, body = self.admin.call("POST", "", {"tenant_id": self.tenant, "quota": quota})
        if status != 202:
            raise StepFailed(f"POST /v1/admin/tenants answered {status}: {body}")
        got = ((body.get("tenant") or {}).get("quota") or {}).get("requests_per_day")
        if got != self.requests_per_day:
            raise StepFailed(
                f"202 for a create that is not this run's (quota.requests_per_day {got}, "
                f"expected {self.requests_per_day}): another run is creating {self.tenant}"
            )
        self.created = True

        def active():
            t = self._tenant()
            if t["status"] == "ACTIVE":
                return t
            runs = self.aws.executions(PROVISION_SM, f"provision-{self.tenant}-")
            if runs and runs[0]["status"] in ("FAILED", "TIMED_OUT", "ABORTED"):
                r = runs[0]
                raise StepFailed(
                    f"provision run {r['name']} {r['status']}: {r.get('error')} {r.get('cause')}"
                )
            return None

        t = self._wait("the tenant to become ACTIVE", active)
        if not t.get("owner_task"):
            raise StepFailed("tenant is ACTIVE but has no owner_task in the placement table")
        return f"ACTIVE on {t['owner_task']}"

    def create_user(self) -> str:
        self.user_email = f"e2e+{self.tenant}@example.com"
        password = "E2e" + secrets.token_hex(8) + "A1"
        self.aws.create_tenant_user(self.pool_id, self.user_email, password, self.tenant)
        self.db = self.data_client(self.user_email, password)
        return self.user_email

    def _try(self, fn) -> tuple[bool, Any]:
        try:
            return True, fn()
        except ForbiddenError as e:
            return False, e

    def _gateway(self, fn):
        """Run `fn`, retrying while API Gateway answers 403 TENANT_NOT_PROVISIONED.

        A new tenant's usage plan reaches API Gateway's hosts one by one: for a while after
        create, one call can pass and the next be refused (seen in dev: 200, then 403, 18 s
        after the plan was made). That 403 comes from the gateway before the request reaches
        the data plane, so the statement never ran and retrying it is safe, INSERT included.
        """

        def attempt():
            try:
                return (fn(),)
            except ForbiddenError as e:
                if e.code != NOT_PROVISIONED:
                    raise
                return None

        return self._wait("the tenant's usage plan to reach every API Gateway host", attempt)[0]

    def sql(self) -> str:
        # Right after create the edge may still answer 403 for up to ~15 s (authorizer caches,
        # usage plan propagation).
        def first():
            ok, res = self._try(lambda: self.db.execute("CREATE TABLE IF NOT EXISTS t (x INTEGER)"))
            return ok

        self._wait("the first statement to be accepted (403 until the edge caches expire)", first)
        self._gateway(lambda: self.db.execute("INSERT INTO t VALUES (?)", [1]))
        rows = self._gateway(lambda: self.db.query("SELECT x FROM t"))["rows"]
        if rows != [[1]]:
            raise StepFailed(f"expected rows [[1]], got {rows}")
        return "exec + query returned [[1]]"

    def suspend(self) -> str:
        status, body = self.admin.call("POST", f"/{self.tenant}/suspend")
        if status != 200 or body["tenant"]["status"] != "SUSPENDED":
            raise StepFailed(f"suspend answered {status}: {body}")

        def refused():
            ok, res = self._try(lambda: self.db.query("SELECT x FROM t"))
            # A late usage-plan 403 is not the suspension taking effect.
            return (not ok) and res.code != NOT_PROVISIONED and res

        err = self._wait("queries to be refused with 403", refused, timeout=90)
        return f"SUSPENDED; queries now get 403 {err.code}"

    def resume(self) -> str:
        status, body = self.admin.call("POST", f"/{self.tenant}/resume")
        if status != 200 or body["tenant"]["status"] != "ACTIVE":
            raise StepFailed(f"resume answered {status}: {body}")

        def served():
            ok, res = self._try(lambda: self.db.query("SELECT x FROM t"))
            return res if ok else None

        res = self._wait("queries to be served again", served, timeout=90)
        if res["rows"] != [[1]]:
            raise StepFailed(f"data changed across suspend/resume: {res['rows']}")
        return "ACTIVE; data intact"

    def rebalance_dry_run(self) -> str:
        d = self.aws.run_to_end(REBALANCE_SM, {"dry_run": True}, self.timeout)
        if d["status"] != "SUCCEEDED":
            raise StepFailed(f"dry run ended {d['status']}: {d.get('error')} {d.get('cause')}")
        output = json.loads(d.get("output") or "{}")
        plan = output.get("plan", output)
        return f"plan: moves={plan.get('moves')} load={plan.get('load')}"

    def delete(self) -> str:
        status, body = self.admin.call("DELETE", f"/{self.tenant}")
        if status != 202:
            raise StepFailed(f"DELETE answered {status}: {body}")

        def settled():
            t = self._tenant()
            if t["status"] == "DELETED":
                return "DELETED"
            runs = self.aws.executions(DELETE_SM, f"delete-{self.tenant}-")
            if runs and runs[0]["status"] in ("FAILED", "TIMED_OUT", "ABORTED"):
                r = runs[0]
                if r.get("error") in DELETE_BLOCKED_ERRORS:
                    raise StepBlocked(
                        f"run {r['name']} stopped at ReleaseOnWorkers ({r['error']}): the worker "
                        "has no DELETE /tenants/{id} yet. Tenant stays DELETING, backups and key "
                        "untouched. Retry DELETE once the endpoint ships."
                    )
                raise StepFailed(
                    f"delete run {r['name']} {r['status']}: {r.get('error')} {r.get('cause')}"
                )
            return None

        self._wait("the tenant to become DELETED", settled)

        def refused():
            ok, res = self._try(lambda: self.db.query("SELECT 1")) if self.db else (False, None)
            return not ok

        self._wait("queries for the deleted tenant to be refused", refused, timeout=90)
        return "DELETED; queries refused"

    def cleanup(self) -> None:
        if self.user_email:
            try:
                self.aws.delete_user(self.pool_id, self.user_email)
                self.out(f"(deleted Cognito user {self.user_email})")
            except Exception as e:  # noqa: BLE001
                self.out(f"(could not delete Cognito user {self.user_email}: {e})")

    def run(self, *, keep: bool = False, rebalance_dry_run: bool = False) -> list[Result]:
        if self._run("1. provision (POST /v1/admin/tenants -> ACTIVE, placed)", self.provision):
            ok = self._run("2. tenant user (Cognito, group tenant_user)", self.create_user)
            ok = ok and self._run("3. SQL through the edge (exec, insert, query)", self.sql)
            if ok and self._run("4. suspend (403 at the edge)", self.suspend):
                self._run("5. resume (served again, data intact)", self.resume)
            else:
                self.skip("5. resume (served again, data intact)", "suspend did not pass")
        else:
            for name in ("2. tenant user", "3. SQL", "4. suspend", "5. resume"):
                self.skip(name, "provision did not pass")

        if rebalance_dry_run:
            self._run("6. rebalance dry run (plan only)", self.rebalance_dry_run)
        else:
            self.skip("6. rebalance dry run", "not asked (--rebalance-dry-run)")

        if keep:
            self.skip("7. delete", "--keep")
        elif not self.created:
            self.skip("7. delete", "this run did not create the tenant, so it is left alone")
            self.cleanup()
        else:
            self._run("7. delete (DELETE -> DELETED)", self.delete)
            self.cleanup()
        return self.results


def preflight(aws, out=print) -> tuple[dict, list[Result]]:
    """Stacks, SSM parameters, running workers and flags. Returns the edge outputs."""
    results: list[Result] = []
    out("--> 0. preflight")
    missing = aws.missing_parameters(REQUIRED_PARAMETERS)
    if missing:
        results.append(Result("0. SSM parameters", FAIL, f"missing: {', '.join(missing)}"))
    else:
        results.append(Result("0. SSM parameters", PASS, "all present"))

    edge = aws.stack_outputs(EDGE_STACK)
    need = [k for k in ("ApiUrl", "UserPoolId", "SdkClientId") if k not in edge]
    results.append(
        Result("0. EdgeStack outputs", FAIL, f"missing {need}") if need
        else Result("0. EdgeStack outputs", PASS, edge["ApiUrl"])
    )

    if not missing:
        cluster = aws.parameter("/mtdb/dev/worker-cluster/cluster-name")
        service = aws.parameter("/mtdb/dev/worker-cluster/service-name")
        n = aws.running_workers(cluster, service)
        results.append(
            Result("0. worker tasks", PASS if n else FAIL, f"{n} running in {service}")
        )

    # Background automation would move or adopt the test tenant mid-run, so both switches must be
    # verifiably off: FAIL when a rule is ENABLED, missing, or its state can't be read.
    for label, sm in (("rebalance schedule", REBALANCE_SM), ("failover rule", FAILOVER_SM)):
        step = f"0. {label} disabled"
        try:
            states = aws.rule_states(aws.state_machine_arn(sm))
        except Exception as e:  # noqa: BLE001
            results.append(Result(step, FAIL, f"could not read the rule state: {e}"))
            continue
        if not states:
            results.append(Result(step, FAIL, f"no EventBridge rule targets {sm}; can't verify"))
        elif any(state != "DISABLED" for state in states):
            results.append(Result(step, FAIL, f"state {'/'.join(states)}; deploy with it off"))
        else:
            results.append(Result(step, PASS, "DISABLED"))
    for r in results:
        out(f"    {r.outcome}: {r.step}: {r.detail}")
    return edge, results


def summary(results: list[Result], out=print) -> int:
    out("\nSummary")
    for r in results:
        out(f"  {r.outcome:8} {r.step}" + (f"  ({r.detail})" if r.detail else ""))
    failed = any(r.outcome == FAIL for r in results)
    blocked = [r.step for r in results if r.outcome == BLOCKED]
    if blocked:
        out("\nBLOCKED steps wait on worker endpoints (see docs/e2e-runbook.md).")
    return 1 if failed else 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument(
        "--tenant",
        default=time.strftime("e2e-%Y%m%d-%H%M%S-", time.gmtime()) + secrets.token_hex(2),
    )
    p.add_argument("--keep", action="store_true")
    p.add_argument("--rebalance-dry-run", action="store_true")
    p.add_argument("--timeout", type=float, default=300.0)
    args = p.parse_args(argv)

    admin_user = os.environ.get("MTDS_ADMIN_USERNAME")
    admin_password = os.environ.get("MTDS_ADMIN_PASSWORD")
    if not admin_user or not admin_password:
        print("Set MTDS_ADMIN_USERNAME and MTDS_ADMIN_PASSWORD (a user in the Cognito admin group).")
        return 2

    aws = Aws()
    try:
        edge, pre = preflight(aws)
    except StepFailed as e:
        print(f"    FAIL: {e}")
        return 1
    if any(r.outcome == FAIL for r in pre):
        return summary(pre)

    api_url, client_id = edge["ApiUrl"], edge["SdkClientId"]
    admin_client = Client.from_password(api_url, admin_user, admin_password, client_id=client_id)
    print(f"tenant: {args.tenant}   api: {api_url}")

    path = HappyPath(
        aws=aws,
        admin=AdminApi(api_url, admin_client.access_token),
        data_client=lambda u, pw: Client.from_password(
            api_url, u, pw, client_id=client_id, max_retries=1
        ),
        tenant=args.tenant,
        pool_id=edge["UserPoolId"],
        timeout=args.timeout,
    )
    path.run(keep=args.keep, rebalance_dry_run=args.rebalance_dry_run)
    return summary(pre + path.results)


if __name__ == "__main__":
    sys.exit(main())
