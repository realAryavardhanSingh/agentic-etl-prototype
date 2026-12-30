"""Who proposes repairs. Every proposal carries the label of its source.

A proposer sees a bundle of evidence: never which fault it is, never the answer.
Only the simulated agent reads the answer key, because its error rate is the experiment.
"""

import math
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from random import Random
from typing import Any

from agentic_etl.events import CONTRACT, DEVICES, EVENT_TYPES, Row
from agentic_etl.faults import Fault
from agentic_etl.repairs import (
    MAX_ACTIONS,
    MONEY,
    AddColumn,
    CastColumn,
    Dedup,
    FillMissing,
    MapEnum,
    Plan,
    Quarantine,
    RenameColumn,
    ScaleColumn,
    ShiftTime,
    SwapColumns,
    Where,
)
from agentic_etl.sensors import Finding, Profile, lags, summarise

RECORDED = "Recorded AI answer"
RULES = "Rule-based, no AI"
DIAL = "Simulated agent"
MAX_PROPOSALS = 3

CONTRACT_TEXT = {
    "event_id": "text, unique",
    "event_timestamp": "ISO time, no time zone",
    "event_type": sorted(EVENT_TYPES),
    "user_id": "whole number, 1000 to 9999",
    "amount": "number in dollars, above 0 and at most 1000",
    "device": sorted(DEVICES),
}
CONDITION = (
    'null, or {"col": column, "op": "==" | ">" | "missing" | "not_number", '
    '"value": text or number, null for "missing" and "not_number"}'
)
ACTION_TEXT = {
    "RenameColumn": {"old": "column", "new": "column"},
    "CastColumn": {
        "col": "column",
        "how": "strip_currency (reads text like $5.75 as 5.75) or strip_currency_int (as 5)",
    },
    "ScaleColumn": {"col": "column", "factor": "number to multiply by", "where": CONDITION},
    "AddColumn": {"col": "column to accept as part of the table"},
    "MapEnum": {"col": "column", "mapping": "object from old label to new label"},
    "SwapColumns": {"a": "column", "b": "column"},
    "ShiftTime": {"col": "column", "hours": "number of hours to add, may be negative"},
    "FillMissing": {"col": "column", "value": "text or number to write where there is none"},
    "Dedup": {"key": "column; keeps one row for each value"},
    "Quarantine": {"where": CONDITION + "; holds back matching rows, must not be null"},
}


@dataclass(frozen=True)
class Proposal:
    plan: Plan
    reason: str
    label: str


def bundle(
    findings: Sequence[Finding], broken_rows: Sequence[Row], k: int, profile: Profile
) -> dict[str, Any]:
    """Everything a proposer may see."""
    odd, fine = [], []
    for row in broken_rows:
        (odd if CONTRACT.violations(row) else fine).append(row)
    sample = (odd[:4] + fine[:8] + odd[4:])[:8]
    return {
        "contract": CONTRACT_TEXT,
        "healthy_profile": profile.summary,
        "current_profile": summarise(broken_rows, lags(broken_rows, k)),
        "findings": [asdict(f) | {"share": round(f.share, 3)} for f in findings],
        "sample_rows": sample,
        "allowed_actions": ACTION_TEXT,
        "most_actions_in_a_plan": MAX_ACTIONS,
    }


class DialProposer:
    """An agent that is wrong as often as we want it to be."""

    def __init__(self, error: float, seed: str) -> None:
        if not 0 <= error <= 1:
            raise ValueError("error must be between 0 and 1")
        self.error, self.seed = error, seed

    def propose(self, fault: Fault) -> list[Proposal]:
        rng = Random(f"{self.seed}/dial/{fault.name}")
        wrong = rng.sample(fault.wrong, len(fault.wrong))
        reason = "drawn at random by the simulated agent"
        proposals = []
        for _ in range(MAX_PROPOSALS):
            is_wrong = rng.random() < self.error
            plan = (wrong.pop() if wrong else None) if is_wrong else fault.right
            if plan is None:
                break
            proposals.append(Proposal(plan, reason, DIAL))
            if not is_wrong:
                break  # a second copy of the right repair would add nothing
        return proposals


class RuleProposer:
    """A fixed ranking of repairs, read off the evidence."""

    def propose(self, evidence: dict[str, Any]) -> list[Proposal]:
        ranked: list[tuple[Plan, str]] = []
        for guess in (_columns, _swap, _text, _missing, _scale, _labels, _clock, _repeats):
            ranked += guess(evidence)
        ranked.append(((), "nothing else fits, so change nothing"))
        unique = {repr(plan): Proposal(plan, reason, RULES) for plan, reason in reversed(ranked)}
        return list(reversed(unique.values()))[:MAX_PROPOSALS]


type Guess = list[tuple[Plan, str]]


def _found(evidence: dict[str, Any], column: str, words: str) -> bool:
    return any(f["column"] == column and words in f["message"] for f in evidence["findings"])


def _columns(evidence: dict[str, Any]) -> Guess:
    now = evidence["current_profile"]["columns"]
    new = [c for c in now if c not in CONTRACT.columns]
    gone = [c for c in CONTRACT.columns if c not in now]
    if new and gone:
        return [
            ((RenameColumn(new[0], gone[0]),), f"{gone[0]} is gone and {new[0]} is new"),
            ((AddColumn(gone[0]),), f"{gone[0]} is gone"),
        ]
    return [((AddColumn(c),), f"{c} is new and nothing else changed") for c in new[:1]]


def _swap(evidence: dict[str, Any]) -> Guess:
    if _found(evidence, "user_id", "whole number") and _found(evidence, "amount", "outside"):
        reason = "both number columns broke at once, each looks like the other"
        return [((SwapColumns("user_id", "amount"),), reason)]
    return []


def _text(evidence: dict[str, Any]) -> Guess:
    if not _found(evidence, "amount", "not a number"):
        return []
    texts = [r["amount"] for r in evidence["sample_rows"] if isinstance(r.get("amount"), str)]
    if texts and all(MONEY.fullmatch(t) for t in texts):
        return [
            ((CastColumn("amount", "strip_currency"),), "the text reads as money"),
            ((CastColumn("amount", "strip_currency_int"),), "the text reads as money"),
        ]
    usual = evidence["healthy_profile"]["columns"]["amount"]["median"]
    return [
        ((Quarantine(Where("amount", "not_number")),), "the text can't be read as money"),
        ((FillMissing("amount", usual),), "a usual amount might do"),
    ]


def _missing(evidence: dict[str, Any]) -> Guess:
    if "amount" not in evidence["current_profile"]["columns"]:
        return []
    if not _found(evidence, "amount", "missing"):
        return []
    usual = evidence["healthy_profile"]["columns"]["amount"]["median"]
    return [
        ((Quarantine(Where("amount", "missing")),), "the amounts can't be known"),
        ((FillMissing("amount", usual),), "a usual amount might do"),
    ]


def _scale(evidence: dict[str, Any]) -> Guess:
    if not _found(evidence, "amount", "outside"):
        return []
    usual = evidence["healthy_profile"]["median_amount_by_device"]
    now = evidence["current_profile"]["median_amount_by_device"]
    powers = {d: round(math.log10(now[d] / usual[d])) for d in usual if now.get(d)}
    off = {d: p for d, p in powers.items() if p}
    if not off:
        return []
    power = max(off.values(), key=abs)
    factor = 10.0**-power
    everywhere = ((ScaleColumn("amount", factor, None),), f"amounts are {10**power} times too high")
    if len(off) == len(powers):
        return [everywhere]
    device = next(iter(off))
    only = (ScaleColumn("amount", factor, Where("device", "==", device)),)
    return [(only, f"only amounts from {device} are off"), everywhere]


def _labels(evidence: dict[str, Any]) -> Guess:
    out: Guess = []
    for column in ("event_type", "device"):
        usual = evidence["healthy_profile"]["shares"][column]
        now = evidence["current_profile"]["shares"][column]
        new = [name for name in now if name not in usual]
        gone = [name for name in usual if name not in now]
        if new and gone:
            first = min(gone, key=lambda name: abs(usual[name] - now[new[0]]))
            reason = f"{new[0]} is new and about as common as {first} was"
            out.append(((MapEnum(column, {new[0]: first}),), reason))
            continue
        moved = [n for n in usual if abs(usual[n] - now.get(n, 0)) > 0.1]
        if len(moved) == 2 and _found(evidence, column, "usually"):
            a, b = moved
            out.append(((MapEnum(column, {a: b, b: a}),), f"{a} and {b} traded shares"))
    return out


def _clock(evidence: dict[str, Any]) -> Guess:
    if not _found(evidence, "event_timestamp", "arrive"):
        return []
    key = "mean_seconds_from_event_to_arrival"
    hours = round((evidence["current_profile"][key] - evidence["healthy_profile"][key]) / 3600)
    return [((ShiftTime("event_timestamp", hours),), f"times are off by {abs(hours)} hours")]


def _repeats(evidence: dict[str, Any]) -> Guess:
    if _found(evidence, "event_id", "repeat"):
        return [((Dedup("event_id"),), "the same event_id arrives twice")]
    return []
