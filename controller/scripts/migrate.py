#!/usr/bin/env python3
"""Start a canary schema migration (CP-11, `mtdb-dev-migrate-tenants`) and optionally wait for it.

Run from the repo root with AWS credentials for the account the stacks are in:

    python controller/scripts/migrate.py --version 1 --sql-file migrations/0001_add_tag.sql --wait
    python controller/scripts/migrate.py --version 1 --tenants acme,globex --wait   # retry two
    make controller-migrate VERSION=1 SQL=migrations/0001_add_tag.sql

Options:
    --version N            target schema_ver (tenants at N-1 are migrated)
    --sql-file PATH        up.sql for version N; uploaded to migrations/vN/up.sql. Leave it out
                           to reuse what is already uploaded (a retry)
    --tenants a,b          only these tenants (default: every ACTIVE/SUSPENDED tenant at N-1)
    --canary a,b           canary tenants (default: the first --canary-count by id)
    --canary-count K       default 1; 0 for no canary wave
    --wave-size S          tenants per wave after the canary, 1-40 (default 10)
    --threshold PCT        failures allowed per wave, in percent (default 0: any failure halts)
    --wait                 poll until the run ends, print its result, exit 1 if it failed

The workflow and its input: docs/interfaces/migration-workflow.md.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

STATE_MACHINE_NAME = "mtdb-dev-migrate-tenants"
REGION = "us-east-2"


def _ids(value: str | None) -> list[str] | None:
    if not value:
        return None
    return [t.strip() for t in value.split(",") if t.strip()]


def build_input(args: argparse.Namespace) -> dict[str, Any]:
    """The execution input (lambdas/migrate/plan.py validates it again)."""
    out: dict[str, Any] = {
        "version": args.version,
        "canary_count": args.canary_count,
        "wave_size": args.wave_size,
        "failure_threshold_pct": args.threshold,
    }
    if args.sql_file:
        out["sql"] = Path(args.sql_file).read_text()
    for key in ("tenants", "canary"):
        ids = _ids(getattr(args, key))
        if ids:
            out[key] = ids
    return out


def execution_name(version: int, now: datetime | None = None) -> str:
    now = now or datetime.now(UTC)
    return f"migrate-v{version}-{now.strftime('%Y%m%dT%H%M%SZ')}"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--version", type=int, required=True)
    p.add_argument("--sql-file")
    p.add_argument("--tenants")
    p.add_argument("--canary")
    p.add_argument("--canary-count", type=int, default=1)
    p.add_argument("--wave-size", type=int, default=10)
    p.add_argument("--threshold", type=int, default=0)
    p.add_argument("--wait", action="store_true")
    p.add_argument("--region", default=REGION)
    return p.parse_args(argv)


def _state_machine_arn(sfn: Any) -> str:
    for page in sfn.get_paginator("list_state_machines").paginate():
        for machine in page["stateMachines"]:
            if machine["name"] == STATE_MACHINE_NAME:
                return machine["stateMachineArn"]
    raise SystemExit(f"{STATE_MACHINE_NAME} not found: is the control plane deployed here?")


def main(argv: list[str] | None = None) -> int:
    import boto3

    args = parse_args(argv)
    sfn = boto3.client("stepfunctions", region_name=args.region)
    arn = sfn.start_execution(
        stateMachineArn=_state_machine_arn(sfn),
        name=execution_name(args.version),
        input=json.dumps(build_input(args)),
    )["executionArn"]
    print(f"started {arn}")
    print(f"https://{args.region}.console.aws.amazon.com/states/home?region={args.region}"
          f"#/v2/executions/details/{arn}")
    if not args.wait:
        return 0
    while True:
        result = sfn.describe_execution(executionArn=arn)
        if result["status"] != "RUNNING":
            break
        time.sleep(5)
    print(result["status"])
    if result["status"] == "SUCCEEDED":
        print(json.dumps(json.loads(result["output"]), indent=2))
        return 0
    print(f"{result.get('error')}: {result.get('cause')}")
    return 1


if __name__ == "__main__":
    sys.exit(main())
