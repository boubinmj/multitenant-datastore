"""ID-07 usage plans, kept in step with the tenants table by the tenant API (CP-04).

Each tenant has its own API Gateway usage plan and API key on the edge API's `dev` stage.
The authorizer returns the key as `usageIdentifierKey`, so the plan throttles and meters the
tenant's data routes. Without a plan, the tenant's data calls fail with 403 INVALID_API_KEY.

This is the same logic as `edge/infra/edge_api/tenant_usage.py` (`ensure` / `remove`), which
cannot be imported here: the Lambda bundle only has this folder. The names, key prefix and
limits must stay identical; tests/test_tenant_api.py checks them against the edge module.

Both functions are idempotent, so a retried create or delete repairs a half-done sync.
"""

from __future__ import annotations

STAGE = "dev"
USAGE_KEY_PREFIX = "mtds-usage-key-for-tenant-"  # must match the authorizer
DEFAULT_RPS = 10
DEFAULT_PER_DAY = 100_000


def usage_key_for(tenant_id: str) -> str:
    return USAGE_KEY_PREFIX + tenant_id


def plan_name(tenant_id: str) -> str:
    return f"mtds-tenant-{tenant_id}"


def limits_from_quota(quota: dict | None) -> dict:
    quota = quota or {}
    rate = float(quota.get("requests_per_sec", DEFAULT_RPS))
    burst = int(quota.get("burst", max(1, int(rate * 2))))
    per_day = int(quota.get("requests_per_day", DEFAULT_PER_DAY))
    return {"rate": rate, "burst": burst, "per_day": per_day}


def _find_key(apigw, name: str):
    for page in apigw.get_paginator("get_api_keys").paginate(nameQuery=name):
        for key in page.get("items", []):
            if key["name"] == name:
                return key
    return None


def _find_plan(apigw, name: str):
    for page in apigw.get_paginator("get_usage_plans").paginate():
        for plan in page.get("items", []):
            if plan["name"] == name:
                return plan
    return None


def ensure(apigw, api_id: str, tenant_id: str, quota: dict | None) -> dict:
    """Create or update the tenant's plan + key and link them. Returns the limits applied."""
    lim = limits_from_quota(quota)
    name = plan_name(tenant_id)

    key = _find_key(apigw, name) or apigw.create_api_key(
        name=name, value=usage_key_for(tenant_id), enabled=True, tags={"tenant_id": tenant_id}
    )
    plan = _find_plan(apigw, name)
    if plan is None:
        plan = apigw.create_usage_plan(
            name=name,
            description=f"Per-tenant limits for {tenant_id} (ID-07)",
            apiStages=[{"apiId": api_id, "stage": STAGE}],
            throttle={"rateLimit": lim["rate"], "burstLimit": lim["burst"]},
            quota={"limit": lim["per_day"], "period": "DAY"},
            tags={"tenant_id": tenant_id},
        )
    else:
        apigw.update_usage_plan(
            usagePlanId=plan["id"],
            patchOperations=[
                {"op": "replace", "path": "/throttle/rateLimit", "value": f"{lim['rate']:g}"},
                {"op": "replace", "path": "/throttle/burstLimit", "value": str(lim["burst"])},
                {"op": "replace", "path": "/quota/limit", "value": str(lim["per_day"])},
            ],
        )
    linked = apigw.get_usage_plan_keys(usagePlanId=plan["id"]).get("items", [])
    if not any(k["id"] == key["id"] for k in linked):
        apigw.create_usage_plan_key(usagePlanId=plan["id"], keyId=key["id"], keyType="API_KEY")
    return lim


def remove(apigw, tenant_id: str) -> None:
    """Delete the tenant's plan and key, if they exist."""
    name = plan_name(tenant_id)
    plan = _find_plan(apigw, name)
    if plan:
        for k in apigw.get_usage_plan_keys(usagePlanId=plan["id"]).get("items", []):
            apigw.delete_usage_plan_key(usagePlanId=plan["id"], keyId=k["id"])
        for stage in plan.get("apiStages", []):
            apigw.update_usage_plan(
                usagePlanId=plan["id"],
                patchOperations=[
                    {
                        "op": "remove",
                        "path": "/apiStages",
                        "value": f"{stage['apiId']}:{stage['stage']}",
                    }
                ],
            )
        apigw.delete_usage_plan(usagePlanId=plan["id"])
    key = _find_key(apigw, name)
    if key:
        apigw.delete_api_key(apiKey=key["id"])
