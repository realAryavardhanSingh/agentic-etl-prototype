"""A reliability scorecard: many incidents in a row, two service levels, one error budget.

The harm budget limits one trial. This looks at a whole window: how many wrong rows went out,
and how many rows came late. When the error budget is spent, repairs need a person first.
"""

import math
from collections.abc import Sequence
from dataclasses import dataclass
from random import Random
from typing import Any

from agentic_etl.bench import in_parallel
from agentic_etl.count_model import MIXED, incident, simulate
from agentic_etl.params import Params
from agentic_etl.policies import POLICIES

BATCHES = 600
INCIDENTS = 4.0  # on average
RIGHT_ROWS = 0.999  # of all rows of the window
ON_TIME = 0.90  # of all rows, out in the batch they came in or at most 3 batches later
SIGN_OFF = 6  # batches until a person has looked at a repair
PERSON_WRONG = 0.05
POSTMORTEM = 0.20  # of the error budget, spent by one incident
WINDOWS = 2000
ERRORS = (0.1, 0.5, 1.0)


@dataclass
class Window:
    """What happened in 600 batches. `held` counts every row that didn't go out on arrival."""

    rows: int
    wrong: int = 0
    held: int = 0
    incidents: int = 0
    signed_off: int = 0  # incidents in which a person had to agree first
    postmortems: int = 0

    @property
    def error_budget(self) -> int:
        return round((1 - RIGHT_ROWS) * self.rows)

    @property
    def spent(self) -> bool:
        return self.wrong >= self.error_budget

    @property
    def right_enough(self) -> bool:
        return self.wrong <= self.error_budget

    @property
    def fresh_enough(self) -> bool:
        return self.rows - self.held >= ON_TIME * self.rows

    def book(self, wrong: int, held: int, signed_off: bool) -> None:
        self.incidents += 1
        self.wrong += wrong
        self.held = min(self.rows, self.held + held)
        self.signed_off += signed_off
        self.postmortems += wrong > POSTMORTEM * self.error_budget


def poisson(rng: Random, mean: float) -> int:
    count, left = 0, rng.random()
    limit = math.exp(-mean)
    while left > limit:
        left *= rng.random()
        count += 1
    return count


def window(policy: str, error: float, seed: str, p: Params) -> Window:
    """All policies get the same incidents. Once the budget is spent, a person comes first."""
    found = Window(BATCHES * p.n)
    for i in range(poisson(Random(f"{seed}/incidents"), INCIDENTS)):
        name = f"{seed}/{i}"
        person = found.spent
        thetas = incident(name, PERSON_WRONG if person else error, MIXED, p)
        out = simulate(POLICIES[policy](p), thetas, name, p)
        waiting = SIGN_OFF * p.n if person else 0
        found.book(out.wrong_in_trial + out.wrong_after, out.held + waiting, person)
    return found


def _many(job: tuple[str, float, int]) -> dict[str, Any]:
    policy, error, windows = job
    found = [window(policy, error, f"window/{i}", Params()) for i in range(windows)]
    n = len(found)
    return {
        "policy": policy,
        "error": error,
        "windows": n,
        "right_enough": sum(w.right_enough for w in found),
        "fresh_enough": sum(w.fresh_enough for w in found),
        "both": sum(w.right_enough and w.fresh_enough for w in found),
        "mean_wrong": round(sum(w.wrong for w in found) / n, 1),
        "mean_held_share": round(sum(w.held / w.rows for w in found) / n, 4),
        "incidents": sum(w.incidents for w in found),
        "signed_off": sum(w.signed_off for w in found),
        "postmortems": sum(w.postmortems for w in found),
    }


def scorecard(windows: int = WINDOWS, errors: Sequence[float] = ERRORS) -> dict[str, Any]:
    jobs = [(policy, error, windows) for error in errors for policy in POLICIES]
    return {
        "command": "uv run etl scorecard --all",
        "seeds": f"window/0 to window/{windows - 1}",
        "batches": BATCHES,
        "rows": BATCHES * Params().n,
        "mean_incidents": INCIDENTS,
        "levels": {"right_rows": RIGHT_ROWS, "on_time": ON_TIME},
        "error_budget": Window(BATCHES * Params().n).error_budget,
        "results": in_parallel(_many, jobs),
    }


def describe(policy: str, error: float, w: Window) -> str:
    def level(good: bool) -> str:
        return "met" if good else "missed"

    return "\n".join(
        [
            f"{POLICIES[policy](Params()).label}, agent wrong in {error:.0%} of its proposals",
            f"{w.rows:,} rows in {BATCHES} batches, {w.incidents} incidents",
            f"Right rows: {w.wrong:,} wrong rows of {w.error_budget} allowed, "
            f"level {level(w.right_enough)}",
            f"Fresh rows: {1 - w.held / w.rows:.1%} went out on arrival, {ON_TIME:.0%} wanted, "
            f"level {level(w.fresh_enough)}",
            f"Incidents that needed a person first: {w.signed_off}",
            f"Incidents that need a postmortem: {w.postmortems}",
        ]
    )
