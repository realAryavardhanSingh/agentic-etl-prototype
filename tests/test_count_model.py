import pytest

from agentic_etl.count_model import MIXED, incident, simulate, sweep
from agentic_etl.params import Params
from agentic_etl.policies import POLICIES

P = Params()


@pytest.fixture(scope="module")
def half_wrong():
    return {row["policy"]: row for row in sweep(1000, [0.5], MIXED, P)}


def test_every_policy_faces_the_same_candidates_and_the_same_audits():
    thetas = incident("i", 0.5, MIXED, P)
    assert thetas == incident("i", 0.5, MIXED, P)
    runs = {n: simulate(make(P), [0.05] * 3, "s", P) for n, make in POLICIES.items()}
    first = runs["shadow_only"].audits[0]
    for run in runs.values():
        shared = min(len(first), len(run.audits[0]))
        assert run.audits[0][:shared] == first[:shared]


def test_a_right_agent_costs_no_wrong_rows_and_these_many_batches():
    rows = sweep(20, [0.0], MIXED, P)
    assert [r["mean_wrong"] for r in rows] == [0.0] * 6
    assert [r["median_batches_to_full"] for r in rows] == [0, 12, 12, 12, 24, 24]


def test_the_harm_budget_promotes_no_wrong_repair(half_wrong):
    assert half_wrong["harm_budget"]["wrong_promoted"] == 0
    assert half_wrong["harm_budget"]["trials_over_budget"] <= 0.05
    assert half_wrong["shadow_only"]["mean_wrong"] == 0


@pytest.mark.parametrize(
    ("policy", "prototype"),
    [
        ("copy_test", 118),
        ("strict_test", 10.0),
        ("fixed_canary", 174.6),
        ("shadow_only", 0),
        ("harm_budget", 11.5),
    ],
)
def test_the_prototype_numbers_come_back(half_wrong, policy, prototype):
    room = 0.25 * prototype if prototype > 50 else 5
    assert half_wrong[policy]["mean_wrong"] == pytest.approx(prototype, abs=room)


def test_known_limit_a_producer_that_changes_again_breaks_the_budget():
    rows = sweep(400, [1.0], MIXED, P, revert_at=30)
    row = next(r for r in rows if r["policy"] == "harm_budget")
    assert row["trials_over_budget"] > 0
    assert row["max_wrong"] > P.b


def test_every_row_is_released_or_held():
    for make in POLICIES.values():
        out = simulate(make(P), [0.05, 0.0, 0.0], "rows", P)
        assert out.released + out.held == P.n * P.horizon
