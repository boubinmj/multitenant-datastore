"""CLI:  python -m mtds query "select 1"
Env:  MTDS_API_URL, MTDS_USERNAME, MTDS_PASSWORD
"""

import argparse
import json
import os
import sys

from . import Client, MtdsError


def main(argv=None):
    p = argparse.ArgumentParser(prog="mtds")
    p.add_argument("command", choices=["query", "exec"])
    p.add_argument("sql")
    p.add_argument("params", nargs="*")
    a = p.parse_args(argv)
    try:
        db = Client.from_password(os.environ["MTDS_API_URL"], os.environ["MTDS_USERNAME"], os.environ["MTDS_PASSWORD"])
        run = db.query if a.command == "query" else db.execute
        print(json.dumps(run(a.sql, a.params or None), indent=2))
    except MtdsError as err:
        print(f"error: {err}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
