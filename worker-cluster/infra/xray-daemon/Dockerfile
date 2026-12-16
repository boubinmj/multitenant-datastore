# The AWS X-Ray daemon, rebuilt into the CDK bootstrap ECR repo by `cdk deploy`: the tasks run
# in a VPC with no internet access, so they can't pull from public ECR, only through the VPC's
# ECR endpoints. Runs as a sidecar in the worker and router tasks (CL-14).
FROM public.ecr.aws/xray/aws-xray-daemon:latest
