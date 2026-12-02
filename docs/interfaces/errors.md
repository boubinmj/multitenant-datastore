# Error contract (ID-06)

Every error returned by the edge API uses the same JSON body:

```json
{ "error": { "code": "FORBIDDEN", "message": "Tenant not active or route not permitted for this role", "request_id": "..." } }
```

| HTTP | `code` | When |
|---|---|---|
| 400 | `INVALID_REQUEST` | Body fails schema validation (missing `sql`, extra fields, too large) |
| 401 | `UNAUTHORIZED` | Missing, invalid, forged or expired token |
| 403 | `FORBIDDEN` | Tenant not `ACTIVE`, or route not allowed for the caller's role |
| 404 | `NOT_FOUND` | Unknown route |
| 415 | `UNSUPPORTED_MEDIA_TYPE` | Body is not `application/json` |
| 429 | `THROTTLED` / `QUOTA_EXCEEDED` | Rate limit / quota hit (ID-07) |
| 500 | `AUTHORIZER_ERROR` / `INTERNAL` | Something failed on our side |
| 503 | `SERVICE_UNAVAILABLE` | Authorizer could not run (e.g. Lambda concurrency exhausted); retry with backoff |
| 501 | `NOT_IMPLEMENTED` | Admin routes until the Tenant API (CP-04) is connected |

**Backends (tenant router CL-08, Tenant API CP-04) should return errors in the same shape** so clients only parse one format. Suggested extra codes: `SQL_ERROR` (400), `TENANT_BUSY` (409), `QUERY_TIMEOUT` (504).

Always include `request_id` when reporting a bug: it matches API Gateway and Lambda logs.
