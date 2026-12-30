from acceptance import go

from agentic_etl.hard_faults import every_fault


def test_a_look_alike_is_not_repaired_from_memory():
    # Given a memory of the day when every clock ran five hours ahead
    before = go("clock_shift", "search")
    old = before.cases.cases[0].plan
    assert old == every_fault("clock_shift").right
    # When only the phones do, which sets off the same sensors
    trace = go("clock_phones", "search", seed="later", cases=before.cases)
    # Then the old repair is tried on a copy, dropped, and the right one is found
    assert trace.cases.cases[0].plan == old
    assert old not in [p.plan for p in trace.investigations[0].verdict.proposals]
    assert trace.in_use == every_fault("clock_phones").right
    assert trace.totals.wrong_in_trial == 0
