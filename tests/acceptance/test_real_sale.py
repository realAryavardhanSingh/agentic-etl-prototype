import pytest
from acceptance import P, entries, go


@pytest.mark.parametrize("agent", ["recorded", "search"])
def test_a_real_sale_is_not_repaired_for_good(agent):
    # Given a sale: prices fall by 40%, and the data is right
    # When an agent takes it for a fault, or doesn't
    trace = go("real_sale", agent)
    # Then every repair that changes the prices is thrown out, and the data goes out as it is
    assert trace.in_use == ()
    assert trace.steps[-1].state == "healthy"
    assert trace.totals.wrong_in_trial <= P.b
    assert trace.totals.wrong_after == 0
    assert len(entries(trace, "rejected")) == (agent == "search")
