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

.PHONY: console console-test
console: ; python console/serve.py
console-test: ; python -m pytest console/tests -q
