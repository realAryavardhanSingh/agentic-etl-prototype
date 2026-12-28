import json

import pytest

from agentic_etl import engine
from agentic_etl.engine import MOST_BATCHES, Scenario, run
from agentic_etl.handoff import PERSON, Decision
from agentic_etl.hard_faults import every_fault
from agentic_etl.params import Params
from agentic_etl.policies import POLICIES
from agentic_etl.repairs import FillMissing, Quarantine, Where

P = Params()
CENTS = every_fault("cents").right


def go(fault="cents", decision=None, policy="harm_budget", seed="h", **more):
    more = {"proposer": "dial", "error": 1.0} | more
    return run(Scenario(fault, policy, seed=seed, decision=decision, **more), P)


def entries(trace, kind):
    return [e for e in trace.ledger.entries if e.kind == kind]


def test_the_report():
    trace = go()
    report = trace.handoff
    assert "amount is outside the range" in report.detected_by[0]
    assert len(report.tried) == 3
    on_trial = [t for t in report.tried if t.checked]
    assert on_trial
    assert all(t.wrong > 0 and "checked rows were wrong" in t.text for t in on_trial)
    assert all("Refused on a copy" in t.text for t in report.tried if not t.checked)
    assert report.impact["rows_waiting"] > 0
    assert 0 < len(report.checked_rows) <= 5
    assert not any(r.right for r in report.checked_rows)
    assert report.suggestion == CENTS
    data = json.loads(json.dumps(report.to_json()))
    assert data["suggestion"]["repair"] == "multiply amount by 0.01"
    text = report.to_markdown()
    for title in ("Summary", "Impact", "Detection", "What was tried", "Ruled out", "Timeline"):
        assert f"## {title}\n" in text


def test_the_report_does_not_know_what_the_world_did():
    text = json.dumps(go().handoff.to_json())
    assert every_fault("cents").story not in text
    assert "The producer breaks" not in text


def test_the_report_never_depends_on_the_true_count(monkeypatch):
    known = go("cents_tablet", policy="fixed_canary")
    assert known.totals.wrong_in_trial > 0
    count = engine._Run.put_out

    def hidden(self, rows):
        count(self, rows)
        return 0

    monkeypatch.setattr(engine._Run, "put_out", hidden)
    blind = go("cents_tablet", policy="fixed_canary")
    assert blind.totals.wrong_in_trial == 0
    assert blind.handoff == known.handoff


def test_no_report_without_an_escalation():
    assert go(error=0.0).handoff is None


def test_a_tried_repair_is_not_suggested():
    trace = go("real_sale", proposer="search", error=0.0)
    assert trace.handoff.suggestion == ()
    trace = go("most_missing")
    assert trace.handoff.suggestion is None


@pytest.mark.parametrize("policy", POLICIES)
def test_the_right_change_heals_the_pipeline_and_is_learned(policy):
    trace = go(decision=Decision("change", CENTS, "The shop sends cents."), policy=policy)
    if policy == "apply_at_once" and trace.handoff is None:
        return
    assert trace.steps[-1].state in ("healthy", "replaying")
    assert trace.in_use == CENTS
    if policy != "apply_at_once":
        assert trace.cases.cases[-1].plan == CENTS
        assert trace.cases.cases[-1].confirmed_by == "trial of a person's repair"
    (said,) = entries(trace, "decision")
    assert said.label == PERSON
    assert said.data["reason"] == "The shop sends cents."
    assert "second budget of 100 wrong rows" in said.text
    assert len(trace.wrong_in_budget) == 2


def test_approving_the_suggestion():
    trace = go("clock_shift", Decision("approve"))
    assert trace.in_use == every_fault("clock_shift").right
    assert trace.steps[-1].state in ("healthy", "replaying")


def test_approving_when_there_is_no_suggestion():
    trace = go("most_missing", Decision("approve"))
    assert "no suggestion" in entries(trace, "decision")[0].text
    assert trace.steps[-1].state == "escalated"


def test_a_wrong_change_is_caught_and_its_wrong_rows_are_counted():
    trace = go("most_missing", Decision("change", (FillMissing("amount", 30.0),)))
    assert trace.steps[-1].state == "escalated"
    assert trace.in_use is None
    assert trace.cases.cases == ()
    assert len(entries(trace, "decision")) == 1
    assert trace.handoff.tried[-1].label == PERSON
    assert sum(trace.wrong_in_budget) == trace.totals.wrong_in_trial
    assert max(trace.wrong_in_budget) <= P.b


def test_a_change_that_keeps_too_few_rows_is_refused():
    trace = go(decision=Decision("change", (Quarantine(Where("amount", ">", 0)),)))
    assert "only 0% of rows" in entries(trace, "refused")[-1].text
    assert trace.steps[-1].state == "escalated"


def test_reject_lets_nothing_through():
    trace = go(decision=Decision("reject", reason="We wait for the shop."))
    decided = entries(trace, "decision")[0].data["k"]
    assert sum(s.released + s.replayed for s in trace.steps[decided:]) == 0
    assert trace.steps[-1].state == "escalated"
    assert len(trace.wrong_in_budget) == 1


def test_a_decision_on_the_last_batch_still_finishes():
    trace = go(decision=Decision("change", CENTS), batches=12)
    handed_over = max(e.data["k"] for e in entries(trace, "escalated"))
    assert handed_over == 11
    assert trace.in_use == CENTS
    assert len(trace.steps) == 11 + 3 + 60
    late = go(decision=Decision("change", CENTS), batches=MOST_BATCHES)
    assert len(late.steps) <= MOST_BATCHES


@pytest.mark.parametrize(
    "bad",
    [
        {"kind": "maybe"},
        {"kind": "change"},
        {"kind": "approve", "plan": CENTS},
        {"kind": "reject", "plan": ()},
        {"kind": "reject", "after": 0},
    ],
)
def test_an_unclear_decision_is_refused(bad):
    with pytest.raises(ValueError):
        Decision(**bad)
