# Auth / isolation tests (ID-08)

Live suite against the deployed edge API: `edge/infra/tests_live/test_isolation.py`.

```bash
export AWS_PROFILE=CC-Deployer-257656107916 TEST_USER_PASSWORD=<test users' password>
make edge-isolation
```

| Check | Expected |
|---|---|
| Each tenant's token only ever acts as that tenant | 200, own `tenant_id` |
| `X-Tenant-Id` header / `?tenant_id=` with another tenant | ignored, still own tenant |
| `tenant_id` in the body | 400 `INVALID_REQUEST` |
| Missing, garbage, `alg: none` token | 401 |
| Real token with payload edited to another tenant | 401 (signature) |
| Token forged with an attacker key | 401 |
| Expired token | 401 (live: forged; unit: `tests/test_token_expiry.py` with a valid signature) |
| ID token instead of access token | 401 |
| Tenant user on admin route | 403 `FORBIDDEN` |
| Tenant suspended in `mtdb-dev-tenants` | blocked ≤ 30 s (10 s authorizer cache + 5 s status cache); other tenants unaffected |
| Data-plane cross-tenant read | pending ID-05 |

Uses test users `tenant-a-user@example.com` / `tenant-b-user@example.com`; tenant-b is
briefly suspended and always restored.
