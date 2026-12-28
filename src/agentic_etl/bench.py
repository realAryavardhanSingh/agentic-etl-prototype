"""Seeded measurements. Everything in results/ comes from here."""

import dataclasses
import itertools
import json
import math
import subprocess
from collections.abc import Callable, Iterable
from concurrent.futures import ProcessPoolExecutor
from typing import Any

from agentic_etl.count_model import MIXED, SUBTLE, quantile, simulate, sweep
from agentic_etl.engine import Scenario, arriving, healthy_profile, run
from agentic_etl.events import true_batch
from agentic_etl.faults import FAULTS, broken_batch
from agentic_etl.params import Params
from agentic_etl.policies import POLICIES
from agentic_etl.proposers import RuleProposer, bundle
from agentic_etl.recordings import FOLDER, RUNS, SEED
from agentic_etl.repairs import describe, measure, plan_from_json, plan_to_json
from agentic_etl.sensors import DRIFT_LIMIT, contract_findings, deviations, inspect

SEEDS = 20
HEALTHY_BATCHES = 200
QUIET_BATCHES = 60
ROWS = 500
ERRORS = (0.0, 0.1, 0.25, 0.5, 0.75, 1.0)
ROW_ERRORS = (0.0, 0.5, 1.0)
ADVERSARY = (0.005, 0.01, 0.015, 0.02, 0.03, 0.05, 0.1, 0.2, 0.5, 1.0)
REVERT_AT = 30
REVERT_TIMES = range(1, 27)  # a right repair is promoted at batch 24
VISIBLE = tuple(name for name, fault in FAULTS.items() if fault.expect_detection)


def in_parallel(work: Callable[[Any], Any], items: Iterable[Any]) -> list[Any]:
    with ProcessPoolExecutor() as pool:
        return list(pool.map(work, items))


def repair_truth() -> dict[str, Any]:
    """For each fault, how wrong its right repair and its wrong ones are."""
    out: dict[str, Any] = {"seed": "repair-truth", "rows": 5000, "faults": {}}
    for name, fault in FAULTS.items():
        assert fault.right is not None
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


def _sweep(job: tuple[str, float, tuple[float, ...], int, int | None]) -> list[dict[str, Any]]:
    _, error, kinds, incidents, revert_at = job
    return sweep(incidents, [error], kinds, Params(), revert_at)


def _adversary(job: tuple[Params, float, int]) -> dict[str, Any]:
    """Three candidates in a row with the same share of wrong rows."""
    p, theta, incidents = job
    make = POLICIES["harm_budget"]
    thetas = [theta] * p.candidates
    out = [simulate(make(p), thetas, f"adversary/{theta}/{i}", p) for i in range(incidents)]
    wrong = [o.wrong_in_trial for o in out]
    return {
        "rows_wrong": theta,
        "trials": incidents,
        "trials_over_budget": round(sum(w > p.b for w in wrong) / incidents, 4),
        "mean_wrong_in_trial": round(sum(wrong) / incidents, 1),
        "max_wrong_in_trial": max(wrong),
        "promoted": round(sum(o.batches_to_full is not None for o in out) / incidents, 4),
    }


def _revert_time(job: tuple[int, int]) -> dict[str, Any]:
    """A right repair is on trial, and the producer goes back to normal at batch `revert_at`."""
    revert_at, incidents = job
    p = Params()
    make = POLICIES["harm_budget"]
    out = [
        simulate(make(p), [0.0] * p.candidates, f"revert/{i}", p, revert_at)
        for i in range(incidents)
    ]
    wrong = [o.wrong_in_trial for o in out]
    return {
        "revert_at": revert_at,
        "trials": incidents,
        "trials_over_budget": round(sum(w > p.b for w in wrong) / incidents, 4),
        "mean_wrong_in_trial": round(sum(wrong) / incidents, 1),
        "max_wrong_in_trial": max(wrong),
    }


def _row_runs(job: tuple[str, str, float, int]) -> dict[str, Any]:
    fault, policy, error, seeds = job
    traces = [
        run(Scenario(fault, policy, "dial", error, f"rows/{i}"), Params()) for i in range(seeds)
    ]
    totals = [t.totals for t in traces]
    return {
        "fault": fault,
        "policy": policy,
        "error": error,
        "runs": seeds,
        "wrong": [t.wrong_in_trial + t.wrong_after for t in totals],
        "wrong_in_trial": [t.wrong_in_trial for t in totals],
        "leaked_before_detection": [t.leaked_before_detection for t in totals],
        "held": [t.held for t in totals],
        "batches_to_full": [t.batches_to_full for t in totals],
        "wrong_promoted": [t.in_use is not None and not is_good(t.in_use, fault) for t in traces],
    }


def _summarise_rows(details: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out = []
    for error in ROW_ERRORS:
        for policy in POLICIES:
            these = [d for d in details if (d["error"], d["policy"]) == (error, policy)]
            wrong = [w for d in these for w in d["wrong"]]
            trial = [w for d in these for w in d["wrong_in_trial"]]
            full = [b for d in these for b in d["batches_to_full"] if b is not None]
            n = len(wrong)
            out.append(
                {
                    "error": error,
                    "policy": policy,
                    "runs": n,
                    "mean_wrong": round(sum(wrong) / n, 1),
                    "max_wrong": max(wrong),
                    "trials_over_budget": round(sum(w > Params().b for w in trial) / n, 4),
                    "wrong_promoted": round(sum(sum(d["wrong_promoted"]) for d in these) / n, 4),
                    "median_batches_to_full": quantile(full, 0.5) if full else None,
                    "rows_held": round(sum(sum(d["held"]) for d in these) / n),
                    "leaked_before_detection": sum(
                        x for d in these for x in d["leaked_before_detection"]
                    ),
                }
            )
    return out


def row_benchmark(seeds: int, faults: Iterable[str] = VISIBLE) -> list[dict[str, Any]]:
    """Every policy on generated rows, fault by fault."""
    jobs = [(f, p, e, seeds) for e in ROW_ERRORS for f in faults for p in POLICIES]
    return in_parallel(_row_runs, jobs)


def current_commit() -> str | None:
    try:
        done = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True)
    except OSError:
        return None
    return done.stdout.strip() or None


def benchmark(incidents: int, rows: list[dict[str, Any]]) -> dict[str, Any]:
    """The count model on `incidents` incidents a cell, with the row-level runs beside it."""
    p = Params()
    jobs = [
        (name, error, kinds, incidents, revert_at)
        for name, kinds, revert_at in (
            ("mixed", MIXED, None),
            ("subtle", SUBTLE, None),
            ("revert", MIXED, REVERT_AT),
        )
        for error in ERRORS
    ]
    parts: dict[str, list[dict[str, Any]]] = {"mixed": [], "subtle": [], "revert": []}
    for job, part in zip(jobs, in_parallel(_sweep, jobs), strict=True):
        parts[job[0]] += part

    few = max(1, incidents // 5)
    grid = [
        dataclasses.replace(p, m=m, d=d, gamma=gamma, b_inner=inner)
        for m, d, gamma, inner in itertools.product(
            (15, 30, 60), (1, 3, 6), (0.25, 0.5, 1.0), (50, 75)
        )
    ]
    thetas = (0.01, 0.02, 0.05, 0.1, 0.3)
    results = in_parallel(_adversary, [(g, t, few) for g in grid for t in thetas])
    settings = []
    for g, group in zip(grid, itertools.batched(results, len(thetas)), strict=True):
        worst = max(group, key=lambda r: r["trials_over_budget"])
        names = ("m", "d", "gamma", "b_inner")
        settings.append({name: getattr(g, name) for name in names} | worst)

    return {
        "command": f"uv run etl bench --incidents {incidents}",
        "commit": current_commit(),
        "params": dataclasses.asdict(p) | {"prior": list(p.prior)},
        "revert_at": REVERT_AT,
        **parts,
        "revert_times": in_parallel(_revert_time, [(k, few) for k in REVERT_TIMES]),
        "adversary": in_parallel(_adversary, [(p, t, incidents) for t in ADVERSARY]),
        "settings_grid": settings,
        "rows": _summarise_rows(rows),
    }


def recorded_bundle(fault: str) -> dict[str, Any]:
    """The evidence at the moment the sensors stop the stream in a recorded run."""
    start = Scenario.start
    rows = arriving(fault, SEED, start, ROWS)[1]
    findings = inspect(rows, start, healthy_profile())
    return bundle(findings, rows, start, healthy_profile())


def recorded_score() -> dict[str, Any]:
    """How good the recorded answers are, by the same measure as the rules."""
    faults = {}
    for name in VISIBLE:
        first = any_of_three = 0
        for number in range(1, RUNS + 1):
            path = FOLDER / "answers" / f"{name}-{number}.json"
            plans = json.loads(path.read_text(encoding="utf-8"))["plans"]
            good = [is_good(plan_from_json(p["plan"]), name) for p in plans]
            first += bool(good) and good[0]
            any_of_three += any(good)
        faults[name] = {"first_right": first, "any_right": any_of_three, "runs": RUNS}
    answers = RUNS * len(faults)
    return {
        "note": f"{len(faults)} faults are far too few to rate a language model. These numbers "
        "only describe the committed answers.",
        "answers": answers,
        "first_right": sum(f["first_right"] for f in faults.values()),
        "any_right": sum(f["any_right"] for f in faults.values()),
        "faults": faults,
    }
