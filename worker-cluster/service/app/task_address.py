"""This worker task's own address (ip:port), written into the placement table with its lease
so the router can reach it.

1. WORKER_ADDR, if set, wins (docker compose uses "worker:8080").
2. On ECS, the task's private IP comes from the task metadata endpoint v4, which ECS
   injects as ECS_CONTAINER_METADATA_URI_V4. It is link-local, so no internet is needed.
3. Otherwise None: the worker still serves direct calls, but the router can't route to it.
"""

import json
import os
import urllib.request
from collections.abc import Callable, Mapping


def _fetch_json(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=2) as resp:
        return json.load(resp)


def own_address(
    port: int,
    *,
    env: Mapping[str, str] = os.environ,
    fetch_json: Callable[[str], dict] = _fetch_json,
) -> str | None:
    explicit = env.get("WORKER_ADDR")
    if explicit:
        return explicit
    metadata_uri = env.get("ECS_CONTAINER_METADATA_URI_V4")
    if not metadata_uri:
        return None
    # Container metadata: {"Networks": [{"NetworkMode": "awsvpc", "IPv4Addresses": [...]}]}
    for network in fetch_json(metadata_uri).get("Networks", []):
        for ip in network.get("IPv4Addresses", []):
            return f"{ip}:{port}"
    # On ECS but no address: fail at startup rather than run unroutable.
    raise RuntimeError("ECS task metadata has no IPv4 address")
