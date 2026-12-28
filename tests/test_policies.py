import pytest

from agentic_etl.params import Params
from agentic_etl.policies import POLICIES

P = Params()
NAMES = ["apply_at_once", "copy_test", "strict_test", "fixed_canary", "shadow_only", "harm_budget"]


def drive(policy, wrong_per_batch):
    """Batches until the policy decides on its first candidate, and rows released by then."""
    released = 0
    for k in range(P.horizon):
        if policy.state != "trial":
            return k, released
        if k >= P.d:
            outcome = policy.arrive(0, P.m, wrong_per_batch)
            if outcome:
                return k, released
        released += policy.release(P.n)
    return None, released


def test_all_six_policies_are_there():
    assert list(POLICIES) == NAMES
    assert all(make(P).name == name for name, make in POLICIES.items())


@pytest.mark.parametrize(
    ("name", "batches", "released"),
    [
        ("apply_at_once", 0, 0),
        ("copy_test", 12, 0),
        ("strict_test", 12, 0),
        ("fixed_canary", 12, 600),
        ("shadow_only", 24, 0),
    ],
)
def test_time_to_accept_a_clean_repair(name, batches, released):
    policy = POLICIES[name](P)
    assert drive(policy, 0) == (batches, released)
    assert policy.state == "promoted"
    assert policy.release(P.n) == P.n


def test_tolerances():
    # 2 wrong in every 30 audits is 6.7%
    assert drive(POLICIES["copy_test"](P), 2)[0] == 12
    loose, strict = POLICIES["copy_test"](P), POLICIES["strict_test"](P)
    drive(loose, 2)
    drive(strict, 2)
    assert (loose.state, strict.state, strict.candidate) == ("promoted", "trial", 1)


@pytest.mark.parametrize("name", NAMES[1:])
def test_late_results_do_not_reach_the_next_candidate(name):
    policy = POLICIES[name](P)
    drive(policy, P.m)
    assert policy.candidate == 1
    for _ in range(40):
        assert policy.arrive(0, P.m, 0) is None
    assert (policy.state, policy.candidate) == ("trial", 1)


@pytest.mark.parametrize("name", NAMES[1:])
def test_three_bad_candidates_end_with_a_person(name):
    policy = POLICIES[name](P)
    outcomes = [policy.arrive(policy.candidate, P.m, P.m) for _ in range(30)]
    assert [o for o in outcomes if o] == ["reject", "reject", "escalate"]
    assert policy.state == "escalated"
    assert policy.release(P.n) == 0
