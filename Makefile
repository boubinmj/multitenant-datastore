# CDK commands for the worker cluster. Run from the repo root with your venv active and the AWS CDK CLI (`cdk`) installed.

CLUSTER_INFRA_DIR := worker-cluster/infra
CLUSTER_CDK := cd $(CLUSTER_INFRA_DIR) && cdk

.PHONY: cdk-synth cdk-bootstrap cdk-diff cdk-deploy cdk-destroy

cluster-synth:
	$(CLUSTER_CDK) synth

cluster-bootstrap:
	$(CLUSTER_CDK) bootstrap

cluster-diff:
	$(CLUSTER_CDK) diff

cluster-deploy:
	$(CLUSTER_CDK) deploy

cluster-destroy:
	$(CLUSTER_CDK) destroy

# CL-13: point-in-time restore of one tenant's backup into ./<TENANT>-restored.db, using the
# worker image (it has litestream). Your AWS credentials are passed in as env vars.
#   make cluster-pitr BUCKET=<TenantBucketName> TENANT=acme [AT=2026-12-14T15:04:05Z]
#   make cluster-pitr BUCKET=... TENANT=acme LIST=1      # generations and their time spans
CLUSTER_IMAGE := mtdb-worker-local
.PHONY: cluster-pitr cluster-rpo
cluster-pitr:
	docker build -q -t $(CLUSTER_IMAGE) worker-cluster/service
	eval "$$(aws configure export-credentials --format env)" && \
	docker run --rm --user "$$(id -u):$$(id -g)" -v "$(CURDIR):/out" \
	  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
	  -e AWS_REGION=$(or $(AWS_REGION),us-east-2) -e TENANT_BUCKET_NAME=$(BUCKET) \
	  $(CLUSTER_IMAGE) python -m app.pitr $(TENANT) \
	  $(if $(LIST),--list,-o /out/$(TENANT)-restored.db $(if $(AT),--at $(AT)))

# CL-13: measure RPO (time from an acknowledged write to its upload to S3) for one tenant.
# Needs MTDS_API_URL / MTDS_USERNAME / MTDS_PASSWORD for a user of that tenant (see sdk/).
#   make cluster-rpo BUCKET=<TenantBucketName> TENANT=acme [WRITES=30]
cluster-rpo:
	PYTHONPATH=sdk python worker-cluster/scripts/rpo_probe.py \
	  --bucket $(BUCKET) --tenant $(TENANT) --writes $(or $(WRITES),30)

# ---------------------------------------------------------------------------
# Edge layer (identity + API Gateway, ID-xx issues). Run from the repo root
# with your venv active and AWS_PROFILE pointing at the team account.
# ---------------------------------------------------------------------------
EDGE_INFRA_DIR := edge/infra
EDGE_CDK := cd $(EDGE_INFRA_DIR) && cdk

.PHONY: edge-test edge-synth edge-diff edge-deploy edge-destroy

edge-test: ; cd $(EDGE_INFRA_DIR) && python -m pytest tests -q
edge-synth: edge-build ; $(EDGE_CDK) synth
edge-diff: edge-build ; $(EDGE_CDK) diff
edge-deploy: edge-build ; $(EDGE_CDK) deploy
edge-destroy: ; $(EDGE_CDK) destroy

# Vendors Linux (x86_64, Python 3.13) wheels for the authorizer Lambda.
EDGE_AUTH_VENDOR := $(EDGE_INFRA_DIR)/lambdas/authorizer/_vendor
.PHONY: edge-build
edge-build: ; rm -rf $(EDGE_AUTH_VENDOR) && pip install -q --target $(EDGE_AUTH_VENDOR) --implementation cp --python-version 3.13 --only-binary=:all: --platform manylinux2014_x86_64 --platform manylinux_2_28_x86_64 -r edge/requirements.txt

.PHONY: edge-tenant-usage edge-loadtest
edge-tenant-usage: ; cd $(EDGE_INFRA_DIR) && python -m edge_api.tenant_usage $(or $(CMD),ensure) $(TENANT)
edge-loadtest: ; python edge/scripts/loadtest.py --api $(API)

.PHONY: edge-isolation
edge-isolation: ; cd $(EDGE_INFRA_DIR) && EDGE_LIVE=1 python -m pytest tests_live -v -s

.PHONY: sdk-test
sdk-test: ; cd sdk && python -m pytest tests -q

.PHONY: console console-config console-test
console: ; python console/serve.py
# Writes the untracked console/config.local.json (API URL, Cognito domain, console client id)
# from one stack's outputs, so login and API calls target the same deployment.
console-config: ; python console/serve.py --write-config --stack $(or $(STACK),EdgeStack)
console-test: ; python -m pytest console/tests -q

# ---------------------------------------------------------------------------
# Control plane (CP-xx issues). Deploy after the worker cluster (it reads the cluster's SSM
# parameters) and before the edge (the edge reads the tenant API's ARN from SSM).
# Optional switches, each off by default: -c placementRebalanceEnabled=true,
# -c placementFailoverEnabled=true, -c requireWorkerDelete=true (pass with CDK_ARGS=...).
# ---------------------------------------------------------------------------
CONTROLLER_INFRA_DIR := controller/infra
CONTROLLER_CDK := cd $(CONTROLLER_INFRA_DIR) && cdk

.PHONY: controller-test controller-synth controller-diff controller-deploy controller-e2e \
	controller-migrate

controller-test: ; cd $(CONTROLLER_INFRA_DIR) && python -m pytest -q && cd ../scripts && python -m pytest -q
controller-synth: ; $(CONTROLLER_CDK) synth $(CDK_ARGS)
controller-diff: ; $(CONTROLLER_CDK) diff $(CDK_ARGS)
controller-deploy: ; $(CONTROLLER_CDK) deploy $(CDK_ARGS)
# CP-11: roll out a schema migration, canary first, then waves (docs/interfaces/migration-workflow.md).
#   make controller-migrate VERSION=1 SQL=path/to/up.sql [TENANTS=a,b] [WAVE=10] [THRESHOLD=0]
#   make controller-migrate VERSION=1 TENANTS=acme      # retry one tenant, reusing the uploaded SQL
controller-migrate: ; python controller/scripts/migrate.py --version $(VERSION) --wait \
	$(if $(SQL),--sql-file $(SQL)) $(if $(TENANTS),--tenants $(TENANTS)) \
	$(if $(CANARY),--canary $(CANARY)) $(if $(WAVE),--wave-size $(WAVE)) \
	$(if $(THRESHOLD),--threshold $(THRESHOLD))

# End-to-end happy path against the deployed stacks (docs/e2e-runbook.md). Needs
# MTDS_ADMIN_USERNAME / MTDS_ADMIN_PASSWORD. E.g. make controller-e2e ARGS="--rebalance-dry-run"
controller-e2e: ; python controller/scripts/e2e_happy_path.py $(ARGS)
