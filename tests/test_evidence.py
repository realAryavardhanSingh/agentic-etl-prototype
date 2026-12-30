from random import Random

import pytest

from agentic_etl.evidence import bounds

PRIOR = (0.5, 30.0)


def test_known_values():
    assert bounds(0, 0, 0.01, PRIOR) == (0.0, 1.0)
    assert bounds(300, 2, 0.01, PRIOR) == pytest.approx((0.0001477, 0.0364344), abs=1e-6)


def test_the_ends_of_the_scale():
    low, high = bounds(100, 100, 0.01, PRIOR)
    assert high == 1.0
    assert 0.4 < low < 1.0  # loose: the prior expects low rates
    assert bounds(100, 0, 0.01, PRIOR)[0] == 0.0


@pytest.mark.parametrize("n", [1, 30, 700])
def test_the_interval_holds_the_observed_rate_and_moves_with_it(n):
    intervals = [bounds(n, x, 0.01, PRIOR) for x in range(n + 1)]
    for x, (low, high) in enumerate(intervals):
        assert low <= x / n <= high
    assert intervals == sorted(intervals)


@pytest.mark.parametrize("theta", [0.005, 0.02, 0.1])
def test_the_true_rate_rarely_ever_leaves_the_interval(theta):
    """60 looks at a growing sample, 2,000 times. An ordinary interval fails this."""
    misses = 0
    for path in range(2000):
        rng = Random(f"coverage/{theta}/{path}")
        x = 0
        for look in range(1, 61):
            x += rng.binomialvariate(30, theta)
            low, high = bounds(30 * look, x, 0.025, PRIOR)
            if not low <= theta <= high:
                misses += 1
                break
    assert misses / 2000 <= 0.035
