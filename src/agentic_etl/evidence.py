"""How wrong can a repair still be, given the audits so far?

A confidence sequence for a rate: with probability 1 - alpha the true rate stays inside
the interval at every look, so the controller may look after each batch. It inverts a
Beta-binomial mixture likelihood ratio (Ville's inequality). The prior decides how tight
the interval is, never whether it holds.
"""

import functools
import math

GRID = 1e9  # bounds are rounded outward to this grid, so every platform agrees on them


def _log_beta(a: float, b: float) -> float:
    return math.lgamma(a) + math.lgamma(b) - math.lgamma(a + b)


@functools.lru_cache(maxsize=200_000)
def bounds(n: int, x: int, alpha: float, prior: tuple[float, float]) -> tuple[float, float]:
    """Lower and upper bound for the rate after x wrong rows in n audits."""
    if n == 0:
        return 0.0, 1.0
    a, b = prior
    floor = _log_beta(a + x, b + n - x) - _log_beta(a, b) + math.log(alpha)

    def plausible(rate: float) -> bool:
        hits = x * math.log(rate) if x else 0.0
        misses = (n - x) * math.log1p(-rate) if n > x else 0.0
        return hits + misses > floor

    def edge(inside: float, outside: float) -> float:
        for _ in range(50):
            middle = (inside + outside) / 2
            if plausible(middle):
                inside = middle
            else:
                outside = middle
        return outside

    tiny = 1e-12
    observed = min(max(x / n, tiny), 1 - tiny)
    low = 0.0 if x == 0 or plausible(tiny) else edge(observed, tiny)
    high = 1.0 if x == n or plausible(1 - tiny) else edge(observed, 1 - tiny)
    return math.floor(low * GRID) / GRID, math.ceil(high * GRID) / GRID
