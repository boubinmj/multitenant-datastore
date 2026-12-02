"""ID-07 load test: a noisy tenant gets 429s while a quiet tenant is unaffected.

    export NOISY_TOKEN=... QUIET_TOKEN=...
    python edge/scripts/loadtest.py --api https://<id>.execute-api.us-east-2.amazonaws.com/dev/
"""

import argparse
import collections
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BODY = json.dumps({"sql": "select 1"}).encode()
SAMPLES = {}


def call(url, token):
    req = urllib.request.Request(
        url,
        data=BODY,
        method="POST",
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status
    except urllib.error.HTTPError as err:
        SAMPLES.setdefault(err.code, err.read()[:300].decode(errors="replace"))
        return err.code
    except OSError as err:
        return f"network_error: {err}"


def hammer(url, token, seconds, workers):
    counts = collections.Counter()
    lock = threading.Lock()
    deadline = time.monotonic() + seconds

    def worker():
        while time.monotonic() < deadline:
            status = call(url, token)
            with lock:
                counts[status] += 1

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for _ in range(workers):
            pool.submit(worker)
    return counts


def steady(url, token, seconds, rps, out):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        out[call(url, token)] += 1
        time.sleep(1 / rps)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--api", required=True)
    p.add_argument("--seconds", type=int, default=20)
    p.add_argument("--workers", type=int, default=5, help="keep below the account Lambda concurrency limit")
    p.add_argument("--quiet-rps", type=float, default=2)
    a = p.parse_args()
    url = a.api.rstrip("/") + "/v1/query"
    noisy, quiet = os.environ["NOISY_TOKEN"], os.environ["QUIET_TOKEN"]

    quiet_counts = collections.Counter()
    t = threading.Thread(target=steady, args=(url, quiet, a.seconds, a.quiet_rps, quiet_counts))
    t.start()
    print(f"hammering for {a.seconds}s with {a.workers} workers ...")
    noisy_counts = hammer(url, noisy, a.seconds, a.workers)
    t.join()

    print(f"noisy tenant: {dict(noisy_counts)}")
    print(f"quiet tenant: {dict(quiet_counts)}")
    for code, body in SAMPLES.items():
        print(f"sample {code}: {body}")
    ok = noisy_counts.get(429, 0) > 0 and set(quiet_counts) == {200}
    print("PASS: noisy tenant throttled, quiet tenant unaffected" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
