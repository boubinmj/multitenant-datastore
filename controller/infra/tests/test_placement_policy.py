"""CP-07 placement policy (pure functions)."""

from collections import Counter

import pytest
from lambdas.placement.policy import Move, load_after, plan_moves, rank_for_new_tenant

A, B, C = "10.0.0.1:8080", "10.0.0.2:8080", "10.0.0.3:8080"


def _tenants(prefix, n):
    return [f"{prefix}-{i:02d}" for i in range(n)]


# ---- new tenants -------------------------------------------------------------------------


def test_new_tenant_goes_to_least_loaded_task():
    assert rank_for_new_tenant([A, B, C], Counter({A: 3, B: 0, C: 1})) == [B, C, A]


def test_ties_break_by_address():
    assert rank_for_new_tenant([C, A, B], Counter()) == [A, B, C]


def test_load_on_stopped_tasks_is_ignored():
    assert rank_for_new_tenant([A], Counter({"10.9.9.9:8080": 0, A: 5})) == [A]


# ---- rebalance ---------------------------------------------------------------------------


def test_moves_from_busiest_to_idlest_until_balanced():
    owned = {A: _tenants("a", 6), B: [], C: _tenants("c", 1)}
    moves = plan_moves([A, B, C], owned, set(owned[A]), max_moves=10)
    assert moves == [
        Move("a-00", A, B),
        Move("a-01", A, B),
        Move("a-02", A, C),
    ]
    assert load_after([A, B, C], owned, moves) == {A: 3, B: 2, C: 2}


def test_a_spread_of_one_is_balanced():
    owned = {A: _tenants("a", 3), B: _tenants("b", 2)}
    assert plan_moves([A, B], owned, set(owned[A]) | set(owned[B])) == []


def test_max_moves_caps_a_run():
    owned = {A: _tenants("a", 10), B: []}
    moves = plan_moves([A, B], owned, set(owned[A]), max_moves=3)
    assert len(moves) == 3
    assert load_after([A, B], owned, moves) == {A: 7, B: 3}


def test_unmovable_tenants_count_as_load_but_stay():
    owned = {A: ["a-prov", "a-susp", "a-x", "a-y"], B: []}
    moves = plan_moves([A, B], owned, {"a-x"}, max_moves=5)
    assert moves == [Move("a-x", A, B)]


def test_busiest_with_nothing_movable_gives_way_to_the_next():
    owned = {A: _tenants("a", 5), B: _tenants("b", 4), C: []}
    moves = plan_moves([A, B, C], owned, set(owned[B]), max_moves=1)
    assert moves == [Move("b-00", B, C)]


def test_one_task_or_none_means_no_moves():
    assert plan_moves([A], {A: _tenants("a", 9)}, set(_tenants("a", 9))) == []
    assert plan_moves([], {}, set()) == []


def test_tenants_on_tasks_that_are_not_running_are_ignored():
    owned = {"10.9.9.9:8080": _tenants("dead", 5), A: [], B: []}
    assert plan_moves([A, B], owned, set(owned["10.9.9.9:8080"])) == []


def test_plan_is_deterministic():
    owned = {A: _tenants("a", 4), B: _tenants("b", 4), C: []}
    movable = set(owned[A]) | set(owned[B])
    assert plan_moves([A, B, C], owned, movable) == plan_moves([C, B, A], owned, movable)


def test_bigger_threshold_tolerates_more_spread():
    owned = {A: _tenants("a", 4), B: _tenants("b", 2)}
    assert plan_moves([A, B], owned, set(owned[A]), threshold=3) == []
    assert plan_moves([A, B], owned, set(owned[A]), threshold=2) == [Move("a-00", A, B)]


@pytest.mark.parametrize("threshold", [0, 1])
def test_threshold_below_two_would_flip_tenants_back_and_forth(threshold):
    with pytest.raises(ValueError):
        plan_moves([A, B], {}, set(), threshold=threshold)
