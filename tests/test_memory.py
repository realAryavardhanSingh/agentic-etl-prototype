import json

import pytest

from agentic_etl.desk import Desk, probe_from_json
from agentic_etl.engine import arriving
from agentic_etl.faults import FAULTS
from agentic_etl.hard_faults import HARD, PLANTED
from agentic_etl.memory import MOST_CASES, BadCaseFile, CaseFile
from agentic_etl.repairs import MapEnum, Quarantine, RenameColumn, ScaleColumn, Where
from agentic_etl.search import SearchInvestigator
from agentic_etl.sensors import Finding, healthy_profile, inspect

CENTS = FAULTS["cents"].right
AMOUNT = [Finding("contract", "amount", "m", 0.9), Finding("drift", "amount", "m", 1.0)]
CLOCK = [Finding("drift", "event_timestamp", "m", 1.0)]


def desk(name, cases):
    _, rows = arriving(name, "memory", 5, 500)
    profile = healthy_profile()
    return Desk(rows, 5, profile, inspect(rows, 5, profile), cases=cases)


def test_a_confirmed_repair_is_recalled_for_the_same_sensors():
    file = CaseFile().learn(AMOUNT, CENTS, "trial")
    assert [c.plan for c in file.recall(AMOUNT)] == [CENTS]
    assert file.recall(CLOCK) == []
    assert file.recall(AMOUNT[:1])[0].plan == CENTS, "half the signature is enough"


@pytest.mark.parametrize("source", ["person", "", "the agent"])
def test_only_a_trial_confirms_a_repair(source):
    with pytest.raises(ValueError):
        CaseFile().learn(AMOUNT, CENTS, source)


def test_best_match_first_then_the_newest_and_at_most_three():
    plans = [(ScaleColumn("amount", f, None),) for f in (1.5, 2.0, 3.0, 4.0)]
    file = CaseFile().learn(AMOUNT[:1], CENTS, "trial")
    for plan in plans:
        file = file.learn(AMOUNT, plan, "trial")
    assert [c.plan for c in file.recall(AMOUNT)] == plans[:0:-1]


def test_a_repair_seen_twice_is_one_case():
    file = CaseFile().learn(AMOUNT, CENTS, "trial").learn(AMOUNT, CENTS, "trial")
    assert len(file.cases) == 1


def test_a_case_that_misled_twice_is_retired():
    file = CaseFile().learn(AMOUNT, CENTS, "trial").learn(CLOCK, (), "trial")
    once = file.blame(1)
    assert [c.misled for c in once.cases] == [1, 0]
    assert [c.number for c in once.blame(1).cases] == [2]
    assert [c.misled for c in file.cases] == [0, 0], "a case file never changes"


def test_at_most_fifty_cases_and_the_oldest_goes():
    file = CaseFile()
    for i in range(MOST_CASES + 5):
        file = file.learn(AMOUNT, (ScaleColumn("amount", 2.0 + i, None),), "trial")
    assert len(file.cases) == MOST_CASES
    assert file.cases[0].number == 6


def test_long_text_keeps_a_case_out():
    long = "x" * 41
    for plan in (
        (MapEnum("event_type", {long: "view"}),),
        (MapEnum("event_type", {"order": long}),),
        (Quarantine(Where("marketing_campaign", "==", PLANTED)),),
    ):
        assert CaseFile().learn(AMOUNT, plan, "trial") == CaseFile()
    assert CaseFile().learn([Finding("contract", long, "m", 1)], CENTS, "trial") == CaseFile()


def test_saved_and_loaded(tmp_path):
    file = CaseFile().learn(AMOUNT, HARD["pesos_old_accounts"].right, "trial").blame(1)
    file.save(tmp_path / "cases.json")
    assert CaseFile.load(tmp_path / "cases.json") == file


def test_a_repair_of_a_new_column_survives_the_file(tmp_path):
    plan = (RenameColumn("customer", "user_id"),)
    file = CaseFile().learn(AMOUNT, plan, "trial")
    file.save(tmp_path / "cases.json")
    assert CaseFile.load(tmp_path / "cases.json").cases[0].plan == plan


GOOD = {"number": 1, "signature": ["drift:amount"], "plan": [], "confirmed_by": "trial"}


@pytest.mark.parametrize(
    ("text", "why"),
    [
        ("", "empty or damaged"),
        ('{"version": 1, "cases": [', "empty or damaged"),
        ("[]", "not a case file"),
        ('{"version": 1}', "not a case file"),
        ('{"version": 2, "cases": []}', "version 2"),
        ('{"version": 1, "cases": [{}]}', "can't be read"),
        ('{"version": 1, "cases": [3]}', "can't be read"),
        (json.dumps({"version": 1, "cases": [GOOD | {"misled": 7}]}), "out of range"),
        (json.dumps({"version": 1, "cases": [GOOD | {"misled": 0, "plan": "rm"}]}), "read"),
        (
            json.dumps({"version": 1, "cases": [GOOD | {"misled": 0, "confirmed_by": "me"}]}),
            "nothing confirms it",
        ),
    ],
)
def test_a_damaged_file_gives_a_clear_error(text, why, tmp_path):
    path = tmp_path / "cases.json"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(BadCaseFile, match=why):
        CaseFile.load(path)


def learned_from(name):
    at = desk(name, None)
    return CaseFile().learn(at.findings, FAULTS[name].right, "trial")


def test_a_true_repeat_takes_one_test():
    found = SearchInvestigator().investigate(desk("clock_shift", learned_from("clock_shift")))
    assert found.verdict.proposals[0].plan == FAULTS["clock_shift"].right
    assert found.tested == 1


@pytest.mark.parametrize(
    ("before", "now"),
    [("clock_shift", "clock_phones"), ("cents", "pesos_old_accounts")],
)
def test_a_look_alike_is_recalled_but_not_proposed(before, now):
    at = desk(now, learned_from(before))
    recalled = at.ask(probe_from_json({"probe": "recall"}))["cases"]
    assert len(recalled) == 1
    found = SearchInvestigator().investigate(at)
    assert FAULTS[before].right not in [p.plan for p in found.verdict.proposals]
    assert found.tested > 1
