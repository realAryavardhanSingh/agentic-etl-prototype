import json

import pytest

from agentic_etl.bench import is_good, rules_score
from agentic_etl.engine import healthy_profile
from agentic_etl.events import true_batch
from agentic_etl.faults import FAULTS, broken_batch
from agentic_etl.proposers import DialProposer, RuleProposer, bundle
from agentic_etl.repairs import plan_from_json, plan_to_json
from agentic_etl.sensors import inspect

DETECTED = [n for n, f in FAULTS.items() if f.expect_detection]


def evidence(name):
    rows = broken_batch(FAULTS[name], true_batch("p", 0, 500), "p")
    return bundle(inspect(rows, 0, healthy_profile()), rows, 0, healthy_profile())


@pytest.mark.parametrize("name", DETECTED)
def test_the_bundle_gives_nothing_away(name):
    data = evidence(name)
    text = json.dumps(data).lower()
    assert len(data["sample_rows"]) == 8
    for word in [*FAULTS, "right", "wrong", "truth", "fault"]:
        assert word not in text


@pytest.mark.parametrize("name", DETECTED)
def test_the_dial_does_what_it_says(name):
    fault = FAULTS[name]
    for seed in range(30):
        assert DialProposer(0, str(seed)).propose(fault)[0].plan == fault.right
        plans = [p.plan for p in DialProposer(1, str(seed)).propose(fault)]
        assert fault.right not in plans
        assert len(plans) == 3
        assert len({repr(p) for p in plans}) == 3


def test_the_dial_is_wrong_about_as_often_as_asked():
    first = [DialProposer(0.3, str(i)).propose(FAULTS["cents"])[0].plan for i in range(3000)]
    share = sum(p != FAULTS["cents"].right for p in first) / 3000
    assert share == pytest.approx(0.3, abs=0.03)


@pytest.mark.parametrize("name", DETECTED)
def test_the_rules_give_one_to_three_valid_plans(name):
    proposals = RuleProposer().propose(evidence(name))
    assert 1 <= len(proposals) <= 3
    for p in proposals:
        assert plan_from_json(json.loads(json.dumps(plan_to_json(p.plan)))) == p.plan
        assert p.label == "Rule-based, no AI"
        assert p.reason


def test_the_rules_are_scored_not_trusted():
    score = rules_score()["faults"]
    assert list(score) == DETECTED
    assert is_good(FAULTS["cents"].right, "cents")
    assert not is_good(FAULTS["cents"].wrong[0], "cents")
