from acceptance import P, entries, go


def test_a_wrong_repair_is_stopped_inside_the_budget():
    # Given a shop that sends cents, and an agent whose repairs are always wrong
    # When its three repairs go on trial
    trace = go("cents", "dial", error=1.0, seed="demo")
    # Then none is accepted, at most 100 wrong rows got out, and a person is asked
    assert not entries(trace, "promoted")
    assert trace.totals.wrong_in_trial <= P.b
    assert trace.totals.wrong_after == 0
    assert trace.steps[-1].state == "escalated"
    assert len(trace.handoff.tried) == 3
