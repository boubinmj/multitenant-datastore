"""Stand-in for `litestream replicate -config FILE`, used by test_drain.py's durability tests.

It behaves like Litestream where the CL-10 guarantees depend on it:
- reads the per-tenant config the worker writes (the db path, the bucket and the gen-{epoch} path),
- uploads a copy of the database at startup, then every FAKE_SYNC_INTERVAL seconds
  (default: effectively never, so only the startup copy and the final sync reach "S3"),
- on SIGTERM does a final upload and exits 0.

"S3" is a directory: $FAKE_S3_DIR/{bucket}/{path}/db.sqlite. A process killed with SIGKILL
does no final upload, which is how the tests show what a crash would lose.
"""

import json
import os
import signal
import sqlite3
import sys
import time
from pathlib import Path


def upload(db: Path, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".tmp")
    src = sqlite3.connect(f"{db.resolve().as_uri()}?mode=ro", uri=True)
    out = sqlite3.connect(tmp)
    try:
        src.backup(out)  # a consistent snapshot of everything committed so far
    finally:
        out.close()
        src.close()
    os.replace(tmp, dest)


def main() -> int:
    if sys.argv[1:3] != ["replicate", "-config"]:
        print(f"fake litestream: unsupported args {sys.argv[1:]}", file=sys.stderr)
        return 2
    config = json.loads(Path(sys.argv[3]).read_text())
    [entry] = config["dbs"]
    db = Path(entry["path"])
    replica = entry["replica"]
    dest = Path(os.environ["FAKE_S3_DIR"]) / replica["bucket"] / replica["path"] / "db.sqlite"
    interval = float(os.environ.get("FAKE_SYNC_INTERVAL", "3600"))

    stopping = False

    def on_sigterm(*_args) -> None:
        nonlocal stopping
        stopping = True

    # Before the first upload, so a test that waits for that upload knows SIGTERM is handled.
    signal.signal(signal.SIGTERM, on_sigterm)
    upload(db, dest)
    next_sync = time.monotonic() + interval
    while not stopping:
        time.sleep(0.01)
        if time.monotonic() >= next_sync:
            upload(db, dest)
            next_sync = time.monotonic() + interval
    upload(db, dest)  # the final sync
    return 0


if __name__ == "__main__":
    sys.exit(main())
