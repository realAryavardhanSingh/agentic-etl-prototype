"""When no repair is left: a report for a person, and what the person decides.

The report follows the form of a blameless postmortem. It holds only what the controller knows,
so never how many wrong rows really went out. A person can be wrong too: an approved or changed
repair goes on trial like any other, on a second budget that the person signs for.
"""

from collections.abc import Sequence
from dataclasses import asdict, dataclass
from typing import Any

from agentic_etl.investigation import CheckedRow, Investigation
from agentic_etl.repairs import Plan, describe, plan_to_json

PERSON = "Decided by a person"
CHOICES = ("approve", "change", "reject")
EXAMPLES = 5


@dataclass(frozen=True)
class Decision:
    kind: str
    plan: Plan | None = None
    reason: str = ""
    after: int = 3  # batches until the person answers

    def __post_init__(self) -> None:
        if self.kind not in CHOICES:
            raise ValueError(f"the decision must be one of {', '.join(CHOICES)}")
        if (self.kind == "change") != (self.plan is not None):
            raise ValueError("a change needs a repair, and only a change takes one")
        if not 1 <= self.after <= 60:
            raise ValueError("a person answers after 1 to 60 batches")


@dataclass(frozen=True)
class Tried:
    plan: Plan
    label: str
    reason: str
    outcome: str
    checked: int = 0
    wrong: int = 0

    @property
    def text(self) -> str:
        if not self.checked:
            return self.outcome
        return f"{self.outcome}: {self.wrong} of {self.checked} checked rows were wrong"

    def to_json(self) -> dict[str, Any]:
        return asdict(self) | {
            "plan": plan_to_json(self.plan),
            "repair": describe(self.plan),
            "text": self.text,
        }


@dataclass(frozen=True)
class Handoff:
    summary: str
    impact: dict[str, int]
    detected_by: tuple[str, ...]
    tried: tuple[Tried, ...]
    ruled_out: tuple[str, ...]
    question: str
    suggestion: Plan | None
    suggested_by: str | None
    timeline: tuple[tuple[int, str], ...]
    checked_rows: tuple[CheckedRow, ...] = ()  # a few that were wrong

    def to_json(self) -> dict[str, Any]:
        plan = self.suggestion
        return {
            "summary": self.summary,
            "impact": self.impact,
            "detected_by": list(self.detected_by),
            "tried": [t.to_json() for t in self.tried],
            "ruled_out": list(self.ruled_out),
            "question": self.question,
            "suggestion": None
            if plan is None
            else {"plan": plan_to_json(plan), "repair": describe(plan), "by": self.suggested_by},
            "timeline": [list(entry) for entry in self.timeline],
            "checked_rows": [
                {"arrived": r.arrived, "repaired": r.repaired, "source": r.source}
                for r in self.checked_rows
            ],
        }

    def to_markdown(self) -> str:
        tried = [
            f"{i}. {describe(t.plan)} ({t.label}). {t.text}." for i, t in enumerate(self.tried, 1)
        ]
        found = describe(self.suggestion) if self.suggestion is not None else "None"
        by = f" ({self.suggested_by})" if self.suggestion is not None else ""
        parts = [
            ("Summary", [self.summary]),
            ("Impact", [f"- {name.replace('_', ' ')}: {n:,}" for name, n in self.impact.items()]),
            ("Detection", [f"- {text}" for text in self.detected_by]),
            ("What was tried", tried or ["Nothing went on trial."]),
            ("Ruled out", [f"- {text}" for text in self.ruled_out] or ["Nothing."]),
            ("Open question", [self.question]),
            ("Suggestion", [f"{found}{by}."]),
            ("Timeline", [f"- batch {k}: {text}" for k, text in self.timeline]),
        ]
        return "\n\n".join(f"## {title}\n" + "\n".join(lines) for title, lines in parts) + "\n"


def open_question(investigations: Sequence[Investigation], tried: Sequence[Tried]) -> str:
    last = investigations[-1] if investigations else None
    if last and last.verdict.kind == "hand_over" and last.verdict.why:
        return last.verdict.why
    if last and (still_open := [s.claim for s in last.suspects if s.state == "open"]):
        return f"Not settled: {'; '.join(still_open)}"
    if tried:
        return "Every repair that was tried failed. What did the producer really change?"
    return "There was no repair to try. What did the producer change?"


def ruled_out(investigations: Sequence[Investigation]) -> tuple[str, ...]:
    if not investigations:
        return ()
    return tuple(s.claim for s in investigations[-1].suspects if s.state == "ruled_out")
