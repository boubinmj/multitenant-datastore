"""CP-07 placement policy: pure functions, no AWS calls.

Load is the number of tenants a task owns right now (live leases). Every tenant counts the
same; per-tenant weights (size, request rate) can replace the count later without changing
the callers.

- New tenants: least-loaded running task first, ties broken by address so the order is stable.
- Failover (CP-08): each orphaned tenant goes to the least-loaded running task, counting the
  tenants already given out in the same run, with the next tasks in that order as fallbacks.
- Rebalance: while the busiest and the idlest running task differ by `threshold` tenants or
  more, move one movable tenant from the busiest to the idlest. At most `max_moves` per run.
  A gap smaller than `threshold` is left alone, so a run never undoes the previous one.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass

# Move only when the gap is at least this many tenants. 2 means a spread of 1 is balanced:
# 5 tenants on 2 tasks stay 3 + 2.
DEFAULT_THRESHOLD = 2
# Each move makes its tenant unavailable for a few seconds, so keep runs small.
DEFAULT_MAX_MOVES = 3


@dataclass(frozen=True)
class Move:
    tenant_id: str
    from_addr: str
    to_addr: str


def rank_for_new_tenant(tasks: list[str], load: Counter) -> list[str]:
    """Running tasks, least loaded first."""
    return sorted(set(tasks), key=lambda addr: (load[addr], addr))


def plan_moves(
    tasks: list[str],
    owned: dict[str, list[str]],
    movable: set[str],
    *,
    threshold: int = DEFAULT_THRESHOLD,
    max_moves: int = DEFAULT_MAX_MOVES,
) -> list[Move]:
    """Moves that even out tenants per task.

    tasks:   running task addresses (only these can give or take tenants)
    owned:   address -> tenant ids it owns (addresses not in `tasks` are ignored)
    movable: tenant ids that may move (e.g. ACTIVE ones); the rest still count as load
    """
    # Moving one tenant across a gap of 1 only swaps the sides, so 2 is the smallest useful gap.
    if threshold < 2:
        raise ValueError("threshold must be at least 2")
    running = sorted(set(tasks))
    if len(running) < 2:
        return []

    holding = {addr: sorted(owned.get(addr, [])) for addr in running}
    moves: list[Move] = []
    moved: set[str] = set()
    # Tasks with nothing left to give (only unmovable tenants) drop out of the donor list.
    exhausted: set[str] = set()

    while len(moves) < max_moves:
        donors = [a for a in running if a not in exhausted]
        if not donors:
            break
        busiest = max(donors, key=lambda a: (len(holding[a]), a))
        idlest = min(running, key=lambda a: (len(holding[a]), a))
        if len(holding[busiest]) - len(holding[idlest]) < threshold:
            break
        candidates = [t for t in holding[busiest] if t in movable and t not in moved]
        if not candidates:
            exhausted.add(busiest)
            continue
        tenant = candidates[0]
        holding[busiest].remove(tenant)
        holding[idlest].append(tenant)
        moved.add(tenant)
        moves.append(Move(tenant_id=tenant, from_addr=busiest, to_addr=idlest))
    return moves


def load_after(tasks: list[str], owned: dict[str, list[str]], moves: list[Move]) -> dict:
    """Tenants per running task once `moves` are done."""
    counts = {addr: len(owned.get(addr, [])) for addr in sorted(set(tasks))}
    for move in moves:
        counts[move.from_addr] -= 1
        counts[move.to_addr] += 1
    return counts


# Fallback targets per orphaned tenant: the chosen task plus this many more, tried in order
# when a task answers the adopt with an error.
FAILOVER_FALLBACKS = 2


def assign_orphans(
    tasks: list[str], load: Counter, tenants: list[str], *, fallbacks: int = FAILOVER_FALLBACKS
) -> dict[str, list[str]]:
    """tenant_id -> running task addresses to try, best first.

    Tenants are placed one by one (sorted by id, so the result is stable), each on the task
    with the fewest tenants counting the ones placed before it, so a dead task's tenants are
    spread over the survivors instead of all landing on the idlest one.
    """
    load = Counter(load)
    out: dict[str, list[str]] = {}
    for tenant in sorted(set(tenants)):
        ranked = rank_for_new_tenant(tasks, load)
        if not ranked:
            return {}
        out[tenant] = ranked[: 1 + fallbacks]
        load[ranked[0]] += 1
    return out
