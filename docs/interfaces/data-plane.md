# Edge → data plane (ID-05)

`/v1/query` and `/v1/exec` are proxied (HTTP_PROXY over a VPC link V2) to the router ALB:
`POST {scheme}://{albDns}:{port}/tenants/{tenant_id}/execute`, body `{"sql", "params"}` passed through.

- `tenant_id` comes **only from the token** (authorizer context): path + `X-Tenant-Id` header.
  `X-Request-Id` = API Gateway request id.
- `/v1/batch` returns 501 until `batchPath` is set.
- HTTP_PROXY passes backend responses through unchanged, so **the router must**:
  return errors as `{"error": {"code", "message", "request_id"}}` and retry `WRONG_OWNER`
  internally (never return it to clients).

## Turning it on (Monday)

Fill `edge/infra/cdk.json` → `context.dataPlane` with values from the router stack:

```json
"dataPlane": {
  "albDns": "internal-....us-east-2.elb.amazonaws.com",
  "targetArn": "arn:aws:elasticloadbalancing:us-east-2:...:listener/app/...",
  "vpcId": "vpc-...",
  "subnetIds": ["subnet-...", "subnet-..."],
  "albSecurityGroupId": "sg-...",
  "port": 80
}
```

Then `make edge-test && make edge-deploy`, and run `make edge-isolation`; the
`test_data_plane_cross_tenant_read` test runs instead of skipping.
Remove the block (set it back to `null`) to fall back to the mock.
