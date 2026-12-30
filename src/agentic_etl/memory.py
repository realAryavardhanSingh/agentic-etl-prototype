"""What the pipeline remembers of past incidents: the sensors, the repair, how it was confirmed.

Only a repair that passed its trial gets in. A remembered repair is a suspect, not an answer:
it has to look right on the held rows of today, and then pass a trial of its own. No row and no
free text is stored, so there is little room for planted text.
"""

import dataclasses
import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from agentic_etl.repairs import BadPlan, Plan, plan_from_json, plan_to_json
from agentic_etl.sensors import Finding

VERSION = 1
MOST_CASES = 50
MOST_RECALLED = 3
MOST_MISSES = 2
ALIKE = 0.5
LONGEST_LABEL = 40
CONFIRMED_BY = ("trial", "trial of a person's repair")


class BadCaseFile(ValueError):
    """The file holds no readable cases."""


@dataclass(frozen=True)
class Case:
    number: int
    signature: tuple[str, ...]  # "sensor:column", sorted
    plan: Plan
    confirmed_by: str
    misled: int = 0

    def to_json(self) -> dict[str, Any]:
        return dataclasses.asdict(self) | {
            "signature": list(self.signature),
            "plan": plan_to_json(self.plan),
        }


def signature(findings: Sequence[Finding]) -> tuple[str, ...]:
    return tuple(sorted({f"{f.sensor}:{f.column}" for f in findings}))


@dataclass(frozen=True)
class CaseFile:
    cases: tuple[Case, ...] = ()

    def recall(self, findings: Sequence[Finding]) -> list[Case]:
        now = set(signature(findings))
        alike = []
        for case in self.cases:
            then = set(case.signature)
            share = len(now & then) / len(now | then) if now | then else 0.0
            if share >= ALIKE:
                alike.append((-share, case.misled, -case.number, case))
        return [case for *_, case in sorted(alike, key=lambda a: a[:3])[:MOST_RECALLED]]

    def learn(self, findings: Sequence[Finding], plan: Plan, confirmed_by: str) -> "CaseFile":
        """Adds a repair that passed its trial. The oldest case makes room."""
        if confirmed_by not in CONFIRMED_BY:
            raise ValueError(f"{confirmed_by!r} doesn't confirm a repair")
        if not _may_be_stored(findings, plan):
            return self
        known = signature(findings)
        kept = tuple(c for c in self.cases if (c.signature, c.plan) != (known, plan))
        number = max((c.number for c in self.cases), default=0) + 1
        return CaseFile((*kept, Case(number, known, plan, confirmed_by))[-MOST_CASES:])

    def blame(self, number: int) -> "CaseFile":
        """A remembered repair failed its trial. The second time retires the case."""
        blamed = (
            dataclasses.replace(c, misled=c.misled + 1) if c.number == number else c
            for c in self.cases
        )
        return CaseFile(tuple(c for c in blamed if c.misled < MOST_MISSES))

    def save(self, path: Path) -> None:
        data = {"version": VERSION, "cases": [c.to_json() for c in self.cases]}
        path.write_text(json.dumps(data, indent=1) + "\n", encoding="utf-8")

    @classmethod
    def load(cls, path: Path) -> "CaseFile":
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (ValueError, RecursionError):
            raise BadCaseFile(f"{path.name} is empty or damaged") from None
        if not isinstance(data, dict) or not isinstance(data.get("cases"), list):
            raise BadCaseFile(f"{path.name} is not a case file")
        if data.get("version") != VERSION:
            raise BadCaseFile(
                f"{path.name} has version {data.get('version')!r}, and this program reads {VERSION}"
            )
        try:
            return cls(tuple(_case(item) for item in data["cases"][-MOST_CASES:]))
        except (BadPlan, KeyError, TypeError, ValueError) as problem:
            raise BadCaseFile(f"{path.name} holds a case that can't be read: {problem}") from None


def _may_be_stored(findings: Sequence[Finding], plan: Plan) -> bool:
    """Long text may be a message to whoever reads the case later."""
    return _no_long_text([[f.column for f in findings], plan_to_json(plan)])


def _no_long_text(value: Any) -> bool:
    if isinstance(value, dict):
        return all(map(_no_long_text, [*value, *value.values()]))
    if isinstance(value, list):
        return all(map(_no_long_text, value))
    return not isinstance(value, str) or len(value) <= LONGEST_LABEL


def _case(item: dict[str, Any]) -> Case:
    names = item["signature"]
    number, misled = item["number"], item["misled"]
    if not isinstance(names, list) or not all(isinstance(n, str) for n in names):
        raise ValueError("the signature is not a list of names")
    if type(number) is not int or type(misled) is not int or not 0 <= misled < MOST_MISSES:
        raise ValueError("a number is out of range")
    if item["confirmed_by"] not in CONFIRMED_BY:
        raise ValueError("nothing confirms it")
    # any short name may be a column, because the producer can invent new ones
    columns = set(re.findall(rf'"(\w{{1,{LONGEST_LABEL}}})"', json.dumps(item["plan"])))
    plan = plan_from_json(item["plan"], columns)
    return Case(number, tuple(names), plan, item["confirmed_by"], misled)
