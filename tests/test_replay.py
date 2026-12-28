import math

import pytest

from agentic_etl.replay import ReplayLoop, gain_limit, ring


@pytest.mark.parametrize("d", range(9))
def test_the_limit_is_where_the_loop_starts_to_swing(d):
    assert gain_limit(d) == pytest.approx(2 * math.cos(d * math.pi / (2 * d + 1)))

    def settles(gain):
        late = ring(gain, d, 4000)[-200:]
        return max(map(abs, late)) < 1

    low, high = 0.0, 3.0
    for _ in range(30):
        middle = (low + high) / 2
        low, high = (middle, high) if settles(middle) else (low, middle)
    assert low == pytest.approx(gain_limit(d), rel=0.03)


def test_a_gain_above_half_the_limit_is_refused():
    ReplayLoop(gain_limit(3) / 2, 3, 500)
    for gain in (gain_limit(3) / 2 + 1e-6, 0.0, -0.1):
        with pytest.raises(ValueError):
            ReplayLoop(gain, 3, 500)


@pytest.mark.parametrize("spare", [500, 1000])
@pytest.mark.parametrize("d", [0, 3, 8])
def test_a_large_backlog_clears_calmly(d, spare):
    loop = ReplayLoop(gain_limit(d) / 2, d, spare)
    releases = [loop.step(10_000)]
    while loop.backlog and len(releases) < 500:
        releases.append(loop.step(0))
    assert loop.backlog == 0
    assert sum(releases) == 10_000
    assert max(releases) <= spare
    moves = [b - a for a, b in zip(releases, releases[1:], strict=False) if b != a]
    turns = sum(a * b < 0 for a, b in zip(moves, moves[1:], strict=False))
    assert turns <= 2


def test_ring_stays_finite_far_past_the_limit():
    assert all(math.isfinite(x) for x in ring(3.0, 8, 5000))
