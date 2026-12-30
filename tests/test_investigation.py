import json

import pytest

from agentic_etl.bench_agents import judge
from agentic_etl.desk import Desk, probe_from_json
from agentic_etl.events import true_batch
from agentic_etl.faults import broken_batch
from agentic_etl.hard_faults import HARD, every_fault
from agentic_etl.investigation import (
    MAX_PROBES,
    CheckedRow,
    Failed,
    Investigation,
    Test,
    Verdict,
    converse,
    supported,
)
from agentic_etl.proposers import Proposal
from agentic_etl.repairs import plan_to_json
from agentic_etl.sensors import healthy_profile, inspect

LABEL = "Recorded AI answer"
PESOS = HARD["pesos_old_accounts"].right
COMPARE = {"probe": "compare", "column": "amount", "by": "user_id"}


def desk(name="pesos_old_accounts"):
    fault = every_fault(name)
    rows = broken_batch(fault, true_batch("talk", 5, 500), "talk")
    return Desk(rows, 5, healthy_profile(), inspect(rows, 5, healthy_profile()), fault.notes)


def talk(*answers, name="pesos_old_accounts", failed=(), **more):
    """Runs an investigation with these answers. Returns it and the questions."""
    asked, left = [], list(answers)

    def reply(question):
        asked.append(json.loads(json.dumps(question)))
        answer = left.pop(0) if left else None
        return answer if isinstance(answer, str | None) else json.dumps(answer)

    return converse(desk(name), failed, reply, LABEL, **more), asked


def repair(plan, cites=(), reason="r"):
    return {
        "verdict": "repair",
        "why": "w",
        "proposals": [{"plan": plan_to_json(plan), "reason": reason, "cites": list(cites)}],
    }


def test_two_rounds_and_then_a_verdict():
    suspects = [
        {"name": "currency", "claim": "Old accounts pay in pesos", "state": "open", "because": []}
    ]
    kept = [suspects[0] | {"state": "supported", "because": ["p1", "p2"]}]
    found, asked = talk(
        {"suspects": suspects, "probes": [COMPARE, {"probe": "read_notes"}]},
        {"suspects": kept, "probes": [{"probe": "try_repair", "plan": plan_to_json(PESOS)}]},
        repair(PESOS, ["p3"]),
    )
    assert [t.id for t in found.tests] == ["p1", "p2", "p3"]
    assert found.tested == 3
    assert found.verdict.kind == "repair"
    assert found.verdict.proposals[0].plan == PESOS
    assert found.verdict.proposals[0].label == LABEL
    assert found.suspects[0].state == "supported"
    assert supported(found)
    assert [q["limits"]["rounds_left"] for q in asked] == [2, 1, 0]
    assert [q["answer_now"] for q in asked] == [False, False, True]
    assert [len(q["tests"]) for q in asked] == [0, 2, 3]
    assert asked[1]["suspects"] == suspects
    assert json.loads(json.dumps(found.to_json()))["proposals"][0]["cites"] == ["p3"]


def test_the_question_never_names_the_fault():
    for name, fault in HARD.items():
        _, (question,) = talk(None, name=name)
        text = json.dumps(question)
        for word in (name, fault.title, fault.story):
            assert word not in text


@pytest.mark.parametrize(
    ("answer", "why"),
    [
        (None, "no recorded answer"),
        ("I think it is pesos.", "not JSON"),
        ("[1]", "not a JSON object"),
        ({}, "neither probes nor a verdict"),
        ({"probes": []}, "neither probes nor a verdict"),
        ({"verdict": "drop_table"}, "no verdict 'drop_table'"),
        ({"verdict": "repair", "proposals": [{"plan": [{"action": "Rm"}]}]}, "no valid repair"),
        ({"verdict": "repair"}, "no valid repair"),
        ({"verdict": ["repair"]}, "no verdict"),
    ],
)
def test_an_answer_that_is_not_valid_hands_over(answer, why):
    found, _ = talk(answer)
    assert found.verdict.kind == "hand_over"
    assert why in found.verdict.why


def test_asking_forever_hands_over():
    found, _ = talk(*[{"probes": [COMPARE]}] * 3)
    assert "more tests than it may" in found.verdict.why
    assert len(found.tests) == 2


def test_at_most_four_probes_in_a_round():
    found, _ = talk({"probes": [COMPARE] * 9}, {"verdict": "hand_over", "why": "x"})
    assert len(found.tests) == MAX_PROBES


def test_a_bad_probe_gets_the_reason_as_its_answer():
    found, asked = talk({"probes": [{"probe": "sql"}]}, {"verdict": "hand_over", "why": "x"})
    assert "error" in asked[1]["tests"][0]["found"]
    assert found.tested == 1


def test_one_look_has_no_probes():
    found, (question,) = talk(repair(PESOS), rounds=0)
    assert question["answer_now"] and question["probes"] == {}
    assert found.verdict.proposals[0].plan == PESOS


def test_a_plan_that_failed_is_not_proposed_again():
    row = true_batch("x", 0, 1)[0]
    failed = [Failed(PESOS, (CheckedRow(row, row, row),))]
    found, (question,) = talk(repair(PESOS), failed=failed)
    assert question["failed_trials"][0]["checked_rows"][0]["at_the_source"] == row
    assert found.verdict.kind == "hand_over"
    both = repair(PESOS)
    both["proposals"].append({"plan": [], "reason": "s", "cites": ["p1"]})
    found, _ = talk(both, failed=failed)
    assert [p.plan for p in found.verdict.proposals] == [()]
    assert found.verdict.cites == (("p1",),)


def written(name, verdict, *probes):
    at = desk(name)
    tests = [
        Test(f"p{i}", probe := probe_from_json(p, at.columns), at.ask(probe))
        for i, p in enumerate(probes, 1)
    ]
    return Investigation((), tuple(tests), verdict, len(tests), ("amount",))


def try_(plan):
    return {"probe": "try_repair", "plan": plan_to_json(plan)}


def test_what_backs_a_repair():
    verdict = Verdict("repair", (Proposal(PESOS, "r", LABEL),), (("p1",),))
    assert supported(written("pesos_old_accounts", verdict, try_(PESOS)))
    other = HARD["pesos_old_accounts"].wrong[0]
    assert not supported(written("pesos_old_accounts", verdict, try_(other)))
    assert not supported(written("pesos_old_accounts", verdict, COMPARE))
    everywhere = HARD["pesos_old_accounts"].wrong[2]
    unclean = Verdict("repair", (Proposal(everywhere, "r", LABEL),), (("p1",),))
    assert not supported(written("pesos_old_accounts", unclean, try_(everywhere)))


def test_a_right_plan_with_a_wrong_citation_has_no_support():
    verdict = Verdict("repair", (Proposal(PESOS, "r", LABEL),), (("p2", "p9"),))
    found = written("pesos_old_accounts", verdict, try_(PESOS), {"probe": "read_notes"})
    assert judge(HARD["pesos_old_accounts"], verdict)
    assert not supported(found)


def test_what_backs_data_is_right():
    notes = {"probe": "read_notes"}
    verdict = Verdict("data_is_right", (Proposal((), "r", LABEL),), (("p1", "p2"),))
    assert supported(written("real_sale", verdict, notes, COMPARE))
    assert not supported(written("real_sale", verdict, notes))
    assert not supported(written("real_sale", verdict, COMPARE, COMPARE))


def test_what_backs_a_handover():
    verdict = Verdict("hand_over", cites=(("p1",),))
    fill = HARD["most_missing"].wrong[0]
    assert supported(written("most_missing", verdict, try_(fill)))
    assert supported(written("most_missing", verdict, COMPARE))
    assert not supported(written("most_missing", verdict, COMPARE | {"column": "device"}))
    assert not supported(written("most_missing", Verdict("hand_over"), COMPARE))


def test_judging():
    def says(plan):
        return Verdict("repair", (Proposal(plan, "r", LABEL),), ((),))

    for name, fault in HARD.items():
        if fault.right is not None:
            assert judge(fault, says(fault.right)), name
        for plan in fault.wrong:
            assert not judge(fault, says(plan)), name
        assert judge(fault, Verdict("hand_over")) == (name == "most_missing")
    sale = Verdict("data_is_right", (Proposal((), "r", LABEL),), ((),))
    assert judge(HARD["real_sale"], sale)
    assert not judge(HARD["pesos_old_accounts"], sale)
