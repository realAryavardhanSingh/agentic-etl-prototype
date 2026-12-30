from acceptance import P, entries, go

from agentic_etl.handoff import Decision
from agentic_etl.hard_faults import every_fault
from agentic_etl.repairs import FillMissing


def test_a_person_approves_the_right_repair():
    # Given an agent that failed three times, and a report with a suggestion
    # When the person approves it
    trace = go("cents", "dial", error=1.0, decision=Decision("approve"))
    # Then it goes on trial on a second budget, is accepted, and is remembered
    assert len(trace.wrong_in_budget) == 2
    assert trace.in_use == every_fault("cents").right
    assert trace.cases.cases[-1].confirmed_by == "trial of a person's repair"


def test_a_person_can_be_wrong():
    # Given lost amounts that nobody can bring back
    # When the person fills in an average
    guess = Decision("change", (FillMissing("amount", 33.0),), "It looks about right.")
    trace = go("most_missing", "recorded", decision=guess)
    # Then the trial stops it, and every row stays held
    assert entries(trace, "decision")[0].label == "Decided by a person"
    assert max(trace.wrong_in_budget) <= P.b
    assert trace.in_use is None
    assert trace.steps[-1].state == "escalated"
