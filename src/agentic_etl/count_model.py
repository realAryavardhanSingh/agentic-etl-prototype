"""A fast model of one incident that counts wrong rows without building any.

Each candidate repair has a share of wrong rows, `theta`. All policies get the same
candidates and the same audit results for the same incident. As in the engine, the rows held
during a trial go out after a repair is accepted, a few at a time, and count as well.
"""

from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass, field
from random import Random
from typing import Any

from agentic_etl.params import Params
from agentic_etl.policies import POLICIES, Policy
from agentic_etl.replay import ReplayLoop, gain_limit
from agentic_etl.watch import AuditWatch

MIXED = (1.0, 0.3, 0.1, 0.05, 0.02)  # wrong rows left by a wrong repair
SUBTLE = (0.015, 0.02, 0.03, 0.05)


@dataclass
class Outcome:
    wrong_in_trial: int = 0
    wrong_after: int = 0
    released: int = 0  # rows that went out in the batch they came in
    replayed: int = 0  # held rows that went out later
    held: int = 0
    batches_to_full: int | None = None
    wrong_promoted: bool = False
    alarm: int | None = None
    audits: dict[int, list[int]] = field(default_factory=dict)


def incident(seed: str, error: float, kinds: Sequence[float], p: Params) -> list[float]:
    """The candidates of one incident. Each is wrong with probability `error`."""
    rng = Random(f"{seed}/incident/{error}")
    return [rng.choice(kinds) if rng.random() < error else 0.0 for _ in range(p.candidates)]


def simulate(
    policy: Policy, thetas: Sequence[float], seed: str, p: Params, revert_at: int | None = None
) -> Outcome:
    """Run one incident. From batch `revert_at` on, every repaired row is wrong."""
    out = Outcome()
    releases = Random(f"{seed}/release/{policy.name}")
    audit_rng = [Random(f"{seed}/audit/{c}") for c in range(len(thetas))]
    watch = AuditWatch(p)
    waiting: list[tuple[int, int]] = []
    late = Random(f"{seed}/replay/{policy.name}")
    loop = ReplayLoop(gain_limit(p.d) / 2, p.d, p.n)
    backlog: deque[tuple[int, float]] = deque()  # rows and their share of wrong ones
    kept: list[tuple[int, int, int]] = []  # for each batch: repair, rows released, wrong audits

    def share(c: int, k: int) -> float:
        return thetas[c] if revert_at is None or k < revert_at else 1.0

    for k in range(p.horizon):
        if k >= p.d and k - p.d < len(waiting):
            candidate, wrong = waiting[k - p.d]
            if policy.state == "promoted":
                if candidate == policy.candidate and watch.add(p.m, wrong):
                    out.alarm = k
            else:
                policy.arrive(candidate, p.m, wrong)
        if out.alarm is not None or policy.state == "escalated":
            out.held += p.n * (p.horizon - k)
            break
        c = policy.candidate
        theta = share(c, k)
        full = policy.state == "promoted"
        fresh = 0
        if full and out.batches_to_full is None:
            out.batches_to_full = k
            out.wrong_promoted = thetas[c] > p.theta_ok
            for batch, (repair, gone, bad) in enumerate(kept):
                backlog.append(_held(p, share(c, batch), repair == c, gone, bad, late))
            fresh = sum(rows for rows, _ in backlog)
        released = policy.release(p.n)
        wrong = releases.binomialvariate(released, theta)
        out.released += released
        out.held += p.n - released
        if full:
            out.wrong_after += wrong
            count = loop.step(fresh)
            out.replayed += count
            out.wrong_after += _replayed(backlog, count, late)
        else:
            out.wrong_in_trial += wrong
        found = audit_rng[c].binomialvariate(p.m, theta)
        out.audits.setdefault(c, []).append(found)
        waiting.append((c, found))
        kept.append((c, released, found))
    return out


def _held(
    p: Params, theta: float, audited: bool, gone: int, bad: int, rng: Random
) -> tuple[int, float]:
    """What is left of one batch when a repair is accepted. If the audits were about this
    repair, the held rows they found wrong stay behind, and the others are known to be right.
    Rows that went out under a rejected repair were taken back, so the whole batch is left."""
    if not audited:
        return p.n, theta
    held = p.n - gone
    known_wrong = rng.binomialvariate(bad, held / p.n)
    known_right = rng.binomialvariate(p.m - bad, held / p.n)
    left = max(0, held - known_wrong)
    unknown = max(0, left - known_right)
    return left, theta * unknown / left if left else 0.0


def _replayed(backlog: deque[tuple[int, float]], count: int, rng: Random) -> int:
    """Take the oldest rows from the backlog and say how many of them are wrong."""
    wrong = 0
    while count:
        rows, theta = backlog.popleft()
        taken = min(rows, count)
        wrong += rng.binomialvariate(taken, theta)
        count -= taken
        if rows > taken:
            backlog.appendleft((rows - taken, theta))
    return wrong


def quantile(values: Sequence[float], share: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(share * len(ordered)))]


def summarise(outcomes: list[Outcome], p: Params) -> dict[str, Any]:
    n = len(outcomes)
    wrong = [o.wrong_in_trial + o.wrong_after for o in outcomes]
    full = [o.batches_to_full for o in outcomes if o.batches_to_full is not None]
    return {
        "incidents": n,
        "mean_wrong": round(sum(wrong) / n, 2),
        "p95_wrong": quantile(wrong, 0.95),
        "max_wrong": max(wrong),
        "max_wrong_in_trial": max(o.wrong_in_trial for o in outcomes),
        "trials_over_budget": round(sum(o.wrong_in_trial > p.b for o in outcomes) / n, 4),
        "wrong_promoted": round(sum(o.wrong_promoted for o in outcomes) / n, 4),
        "never_full": round(1 - len(full) / n, 4),
        "median_batches_to_full": quantile(full, 0.5) if full else None,
        "rows_held": round(sum(o.held for o in outcomes) / n),
        "alarms": round(sum(o.alarm is not None for o in outcomes) / n, 4),
    }


def sweep(
    incidents: int,
    errors: Sequence[float],
    kinds: Sequence[float],
    p: Params,
    revert_at: int | None = None,
) -> list[dict[str, Any]]:
    """Every policy on the same incidents, for each share of wrong proposals."""
    rows = []
    for error in errors:
        cases = [(f"sweep/{i}", incident(f"sweep/{i}", error, kinds, p)) for i in range(incidents)]
        for name, make in POLICIES.items():
            outcomes = [simulate(make(p), thetas, seed, p, revert_at) for seed, thetas in cases]
            rows.append({"error": error, "policy": name, **summarise(outcomes, p)})
    return rows
