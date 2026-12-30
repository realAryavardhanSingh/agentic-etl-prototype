from random import Random

import pytest
from hypothesis import given
from hypothesis import strategies as st

from agentic_etl.budget import HarmBudget
from agentic_etl.evidence import bounds
from agentic_etl.params import Params

P = Params()


def test_nothing_is_released_before_the_first_result():
    budget = HarmBudget(P)
    assert budget.release(500) == 0
    assert budget.arrive(0, 30, 0) is None
    assert budget.release(500) > 0


def test_a_clean_repair_is_promoted_at_batch_24():
    budget = HarmBudget(P)
    for k in range(P.horizon):
        if k >= P.d and budget.arrive(0, P.m, 0) == "promote":
            break
        budget.release(P.n)
    assert k == 24
    assert budget.state == "promoted"
    assert budget.release(P.n) == P.n


def test_a_bad_repair_is_rejected_and_the_third_one_escalates():
    budget = HarmBudget(P)
    assert budget.arrive(0, 30, 30) == "reject"
    assert (budget.candidate, budget.state) == (1, "trial")
    assert budget.arrive(1, 30, 30) == "reject"
    assert budget.arrive(2, 30, 30) == "escalate"
    assert budget.state == "escalated"
    assert budget.release(500) == 0
    assert budget.arrive(2, 30, 0) is None


def test_late_results_never_count_for_the_next_candidate():
    budget = HarmBudget(P)
    budget.arrive(0, 30, 30)
    before = vars(budget).copy()
    assert budget.arrive(0, 30, 30) is None
    assert budget.arrive(0, 30, 0) is None
    assert vars(budget) == before
    assert budget.release(500) == 0


def test_a_rejected_candidate_keeps_its_share_of_the_budget():
    budget = HarmBudget(P)
    budget.arrive(0, 30, 0)
    released = budget.release(500)
    upper = budget.upper
    while budget.candidate == 0:
        budget.arrive(0, 30, 5)
    assert 0 < P.b_inner - budget.room <= released * upper


@pytest.mark.parametrize(("audited", "wrong"), [(30, 31), (-1, 0), (30, -1)])
def test_impossible_results_are_refused(audited, wrong):
    with pytest.raises(ValueError):
        HarmBudget(P).arrive(0, audited, wrong)


steps = st.lists(st.tuples(st.integers(0, 30), st.floats(0, 1), st.integers(0, 5000)), max_size=80)


@given(steps, st.sampled_from([0.0, 0.3, 0.5, 1.0]))
def test_room_is_never_negative_whatever_the_audits_say(steps, gamma):
    """The bounds are kept a second time here, apart from the controller's own books.
    A rejected candidate's account closes at the bound that includes the last evidence."""
    p = Params(gamma=gamma)
    budget = HarmBudget(p)
    seen = [[0, 0] for _ in range(3)]
    upper = [1.0, 1.0, 1.0]
    released = [0, 0, 0]
    for audited, share, rows in steps:
        c = budget.candidate
        before = budget.upper
        wrong = int(share * audited)
        if budget.state == "trial":
            seen[c][0] += audited
            seen[c][1] += wrong
            upper[c] = min(upper[c], bounds(*seen[c], p.alpha / 3, p.prior)[1])
        outcome = budget.arrive(c, audited, wrong)
        if budget.state == "trial" and budget.candidate == c:
            assert budget.upper <= before
            assert budget.upper == upper[c]
        if outcome == "promote":
            assert upper[c] <= p.theta_ok
            break
        r = budget.release(rows)
        assert 0 <= r <= rows
        if budget.state == "trial":
            released[budget.candidate] += r
        assert budget.room >= -1e-9
        assert sum(a * u for a, u in zip(released, upper, strict=True)) <= 75 + 1e-9


@pytest.mark.slow
@pytest.mark.parametrize("theta", [0.005, 0.01, 0.02, 0.05, 0.1, 0.3, 1.0])
def test_an_adversary_rarely_exceeds_the_stated_budget(theta):
    over = 0
    for trial in range(1000):
        rng = Random(f"adversary/{theta}/{trial}")
        budget = HarmBudget(P)
        wrong = 0
        waiting: list[tuple[int, int]] = []
        for k in range(P.horizon):
            if k >= P.d:
                candidate, found = waiting[k - P.d]
                budget.arrive(candidate, P.m, found)
            if budget.state != "trial":
                break
            wrong += rng.binomialvariate(budget.release(P.n), theta)
            waiting.append((budget.candidate, rng.binomialvariate(P.m, theta)))
        over += wrong > P.b
    assert over / 1000 <= 0.05
