"""Seeded measurements. Everything in results/ comes from here."""

import math
from collections.abc import Callable, Iterable
from concurrent.futures import ProcessPoolExecutor
from functools import lru_cache
from typing import Any

from agentic_etl.events import true_batch
from agentic_etl.faults import FAULTS, broken_batch
from agentic_etl.proposers import RuleProposer, bundle
from agentic_etl.repairs import describe, measure, plan_to_json
from agentic_etl.sensors import DRIFT_LIMIT, Profile, contract_findings, deviations, inspect

SEEDS = 20
HEALTHY_BATCHES = 200
QUIET_BATCHES = 60
ROWS = 500


@lru_cache(1)
def healthy_profile() -> Profile:
    return Profile.learn([true_batch("profile", k, ROWS) for k in range(40)])


def in_parallel(work: Callable[[Any], Any], items: Iterable[Any]) -> list[Any]:
    with ProcessPoolExecutor() as pool:
        return list(pool.map(work, items))


def repair_truth() -> dict[str, Any]:
    """For each fault, how wrong its right repair and its wrong ones are."""
    out: dict[str, Any] = {"seed": "repair-truth", "rows": 5000, "faults": {}}
    for name, fault in FAULTS.items():
        rows = []
        for role, plan in [("right", fault.right), *(("wrong", w) for w in fault.wrong)]:
            usable, wrong = measure(plan, fault, "repair-truth", 5000)
            rows.append(
                {
                    "role": role,
                    "repair": describe(plan),
                    "plan": plan_to_json(plan),
                    "rows_usable": round(usable, 4),
                    "passes_ordinary_checks": usable >= 0.5,
                    "rows_wrong": round(wrong, 4),
                }
            )
        out["faults"][name] = rows
    return out


def _detect(seed: int) -> dict[str, Any]:
    profile = healthy_profile()
    alarms, largest = 0, 0.0
    for k in range(HEALTHY_BATCHES):
        rows = true_batch(f"healthy/{seed}", k, ROWS)
        drift = max(z for z, _ in deviations(rows, k, profile))
        alarms += bool(contract_findings(rows)) or drift > DRIFT_LIMIT
        largest = max(largest, drift)
    first: dict[str, int | None] = {}
    for name, fault in FAULTS.items():
        batches = 2 if fault.expect_detection else QUIET_BATCHES
        first[name] = None
        for k in range(batches):
            batch_seed = f"detect/{seed}"
            rows = broken_batch(fault, true_batch(batch_seed, k, ROWS), f"{batch_seed}/{k}")
            if inspect(rows, k, profile):
                first[name] = k + 1
                break
    return {"alarms": alarms, "largest": largest, "first": first}


def detection() -> dict[str, Any]:
    runs = in_parallel(_detect, range(SEEDS))
    faults = {}
    for name, fault in FAULTS.items():
        found = [r["first"][name] for r in runs]
        faults[name] = {
            "batches_looked_at": 2 if fault.expect_detection else QUIET_BATCHES,
            "found_in_first_batch": sum(f == 1 for f in found),
            "found_at_all": sum(f is not None for f in found),
            "runs": SEEDS,
        }
    return {
        "seeds": "healthy/0 to healthy/19 and detect/0 to detect/19",
        "healthy_batches": SEEDS * HEALTHY_BATCHES,
        "false_alarms": sum(r["alarms"] for r in runs),
        "largest_healthy_deviation": round(max(r["largest"] for r in runs), 3),
        "faults": faults,
    }


def _score_rules(name: str) -> dict[str, int]:
    first = any_of_three = 0
    for seed in range(SEEDS):
        batch_seed = f"rules/{seed}"
        rows = broken_batch(FAULTS[name], true_batch(batch_seed, 0, ROWS), batch_seed)
        findings = inspect(rows, 0, healthy_profile())
        proposals = RuleProposer().propose(bundle(findings, rows, 0, healthy_profile()))
        good = [is_good(p.plan, name) for p in proposals]
        first += good[0]
        any_of_three += any(good)
    return {"first_right": first, "any_right": any_of_three, "runs": SEEDS}


def rules_score() -> dict[str, Any]:
    """How often the fixed rules find a repair that leaves at most 1% wrong rows."""
    names = [name for name, fault in FAULTS.items() if fault.expect_detection]
    return {
        "seeds": "rules/0 to rules/19",
        "note": "These rules were written with these faults in mind, so the score says "
        "little about faults they have not seen.",
        "faults": dict(zip(names, in_parallel(_score_rules, names), strict=True)),
    }


_good: dict[tuple[str, str], bool] = {}


def is_good(plan: Any, fault: str) -> bool:
    """At least half of the rows usable, and at most 1% of those wrong."""
    key = (repr(plan), fault)
    if key not in _good:
        usable, wrong = measure(plan, FAULTS[fault], "score", 5000)
        _good[key] = usable >= 0.5 and wrong <= 0.01 and math.isfinite(wrong)
    return _good[key]
