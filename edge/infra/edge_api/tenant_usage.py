"""ID-07: per-tenant usage plans (throttling + daily quota).

Each tenant gets its own API Gateway usage plan and API key. The authorizer
returns the key as usageIdentifierKey (API key source = AUTHORIZER), so
clients never send or see it. Limits come from the tenant's `quota` map in
mtdb-dev-tenants: requests_per_sec, burst, requests_per_day.

    python -m edge_api.tenant_usage ensure tenant-a   # create / update
    python -m edge_api.tenant_usage show tenant-a     # limits + today's usage
    python -m edge_api.tenant_usage remove tenant-a   # delete plan + key
"""

import argparse
import datetime
import json
import sys

REGION = "us-east-2"
STACK = "EdgeStack"
STAGE = "dev"
TENANTS_TABLE = "mtdb-dev-tenants"
USAGE_KEY_PREFIX = "mtds-usage-key-for-tenant-"  # must match the authorizer
DEFAULT_RPS = 10
DEFAULT_PER_DAY = 100_000


def usage_key_for(tenant_id: str) -> str:
    return USAGE_KEY_PREFIX + tenant_id


def plan_name(tenant_id: str) -> str:
    return f"mtds-tenant-{tenant_id}"


def limits_from_item(item: dict) -> dict:
    quota = (item or {}).get("quota") or {}
    rate = float(quota.get("requests_per_sec", DEFAULT_RPS))
    burst = int(quota.get("burst", max(1, int(rate * 2))))
    per_day = int(quota.get("requests_per_day", DEFAULT_PER_DAY))
    return {"rate": rate, "burst": burst, "per_day": per_day}


# ---- AWS plumbing --------------------------------------------------------

def _session():
    import boto3

    return boto3.session.Session(region_name=REGION)


def _api_id(session) -> str:
    outputs = session.client("cloudformation").describe_stacks(StackName=STACK)["Stacks"][0]["Outputs"]
    return next(o["OutputValue"] for o in outputs if o["OutputKey"] == "ApiId")


def _find_key(apigw, name):
    for page in apigw.get_paginator("get_api_keys").paginate(nameQuery=name):
        for key in page.get("items", []):
            if key["name"] == name:
                return key
    return None


def _find_plan(apigw, name):
    for page in apigw.get_paginator("get_usage_plans").paginate():
        for plan in page.get("items", []):
            if plan["name"] == name:
                return plan
    return None


def ensure(tenant_id: str) -> None:
    session = _session()
    apigw = session.client("apigateway")
    item = session.resource("dynamodb").Table(TENANTS_TABLE).get_item(Key={"tenant_id": tenant_id}).get("Item")
    if not item:
        sys.exit(f"tenant {tenant_id!r} not found in {TENANTS_TABLE}")
    lim = limits_from_item(item)
    name = plan_name(tenant_id)

    key = _find_key(apigw, name) or apigw.create_api_key(
        name=name, value=usage_key_for(tenant_id), enabled=True, tags={"tenant_id": tenant_id}
    )
    plan = _find_plan(apigw, name)
    throttle = {"rateLimit": lim["rate"], "burstLimit": lim["burst"]}
    if plan is None:
        plan = apigw.create_usage_plan(
            name=name,
            description=f"Per-tenant limits for {tenant_id} (ID-07)",
            apiStages=[{"apiId": _api_id(session), "stage": STAGE}],
            throttle=throttle,
            quota={"limit": lim["per_day"], "period": "DAY"},
            tags={"tenant_id": tenant_id},
        )
    else:
        apigw.update_usage_plan(
            usagePlanId=plan["id"],
            patchOperations=[
                {"op": "replace", "path": "/throttle/rateLimit", "value": str(lim["rate"])},
                {"op": "replace", "path": "/throttle/burstLimit", "value": str(lim["burst"])},
                {"op": "replace", "path": "/quota/limit", "value": str(lim["per_day"])},
            ],
        )
    linked = apigw.get_usage_plan_keys(usagePlanId=plan["id"]).get("items", [])
    if not any(k["id"] == key["id"] for k in linked):
        apigw.create_usage_plan_key(usagePlanId=plan["id"], keyId=key["id"], keyType="API_KEY")
    print(json.dumps({"tenant_id": tenant_id, "plan": name, **lim}))


def show(tenant_id: str) -> None:
    apigw = _session().client("apigateway")
    name = plan_name(tenant_id)
    plan, key = _find_plan(apigw, name), _find_key(apigw, name)
    if not plan or not key:
        print(f"{tenant_id}: not provisioned (run ensure)")
        return
    today = datetime.datetime.now(datetime.timezone.utc).date().isoformat()
    usage = apigw.get_usage(usagePlanId=plan["id"], keyId=key["id"], startDate=today, endDate=today)
    print(json.dumps(
        {"plan": name, "throttle": plan.get("throttle"), "quota": plan.get("quota"),
         "usage_today": usage.get("items", {})},
        indent=2, default=str,
    ))


def remove(tenant_id: str) -> None:
    apigw = _session().client("apigateway")
    name = plan_name(tenant_id)
    plan = _find_plan(apigw, name)
    if plan:
        for k in apigw.get_usage_plan_keys(usagePlanId=plan["id"]).get("items", []):
            apigw.delete_usage_plan_key(usagePlanId=plan["id"], keyId=k["id"])
        for stage in plan.get("apiStages", []):
            apigw.update_usage_plan(
                usagePlanId=plan["id"],
                patchOperations=[{"op": "remove", "path": "/apiStages", "value": f"{stage['apiId']}:{stage['stage']}"}],
            )
        apigw.delete_usage_plan(usagePlanId=plan["id"])
    key = _find_key(apigw, name)
    if key:
        apigw.delete_api_key(apiKey=key["id"])
    print(f"removed usage plan + key for {tenant_id}")


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description="Per-tenant usage plans (ID-07)")
    p.add_argument("command", choices=["ensure", "show", "remove"])
    p.add_argument("tenant_id")
    a = p.parse_args(argv)
    {"ensure": ensure, "show": show, "remove": remove}[a.command](a.tenant_id)


if __name__ == "__main__":
    main()
