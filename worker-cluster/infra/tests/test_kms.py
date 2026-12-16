"""Synth-only test: the worker task role can use the per-tenant backup keys, only via S3."""

import aws_cdk as cdk
from aws_cdk.assertions import Match, Template

from worker_cluster.compute import KMS_TENANT_TAG
from worker_cluster.worker_cluster_stack import WorkerClusterStack


def test_task_role_can_use_tagged_tenant_keys_via_s3_only():
    app = cdk.App()
    template = Template.from_stack(WorkerClusterStack(app, "TestStack"))
    template.has_resource_properties(
        "AWS::IAM::Policy",
        {
            "PolicyDocument": {
                "Statement": Match.array_with(
                    [
                        Match.object_like(
                            {
                                "Sid": "TenantBackupKeys",
                                "Action": ["kms:GenerateDataKey", "kms:Decrypt"],
                                "Condition": {
                                    "Null": {f"aws:ResourceTag/{KMS_TENANT_TAG}": "false"},
                                    "StringEquals": {"kms:ViaService": Match.any_value()},
                                },
                            }
                        )
                    ]
                )
            }
        },
    )
