"""Fire queries back-to-back; the SDK retries 429s with backoff so all succeed.

    PYTHONPATH=sdk python sdk/examples/burst.py
"""

import os
import time

from mtds import Client

db = Client.from_password(os.environ["MTDS_API_URL"], os.environ["MTDS_USERNAME"], os.environ["MTDS_PASSWORD"])
n = int(os.getenv("N", "30"))
start = time.monotonic()
for i in range(n):
    db.query("select ?", [i])
print(f"{n} queries OK in {time.monotonic() - start:.1f}s, {db.retries} retries after 429/503")
