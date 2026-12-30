from acceptance import P, entries, go


def test_the_agent_learns_from_a_rejection():
    # Given old accounts that pay in pesos, and a search that starts with a rough factor
    trace = go("pesos_old_accounts", "search")
    # When the audits reject its repair
    assert len(entries(trace, "rejected")) == 1
    # Then it looks again with the checked rows, finds the rate of 17.25 pesos, and all rows flow
    first, second = (found.verdict.proposals[0].plan for found in trace.investigations)
    assert first != second == trace.in_use
    assert round(1 / second[0].factor, 2) == 17.25
    assert trace.steps[-1].state == "healthy"
    assert trace.totals.wrong_in_trial <= P.b
