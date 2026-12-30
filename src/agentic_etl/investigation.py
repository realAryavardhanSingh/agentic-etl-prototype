"""An investigation: a few rounds of questions, suspects kept or ruled out, then a verdict.

Whoever answers (a recorded language model, a search) only ever sees a transcript. It asks
typed probes and ends with a repair, with "the data is right", or by handing over to a person.
"""

import json
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from typing import Any, Protocol

from agentic_etl.desk import (
    GROUPS,
    MOST_ROWS,
    BadProbe,
    Desk,
    Probe,
    probe_from_json,
    probe_to_json,
)
from agentic_etl.events import Row
from agentic_etl.proposers import ACTION_TEXT, CONDITION, MAX_PROPOSALS, Proposal, bundle
from agentic_etl.repairs import BadPlan, Plan, plan_from_json, plan_to_json

MAX_ROUNDS = 2
MAX_PROBES = 4
FEEDBACK_ROWS = 30
VERDICTS = ("repair", "data_is_right", "hand_over")
STATES = ("open", "supported", "ruled_out")

RICH_CONDITION = (
    'null, or {"col": column, "op": "==" | ">" | "<" | "missing" | "not_number", "value": text or '
    'number, null for "missing" and "not_number"}, or {"all": [condition, condition]} for two'
)
RICH_ACTION_TEXT = {
    name: {field: text.replace(CONDITION, RICH_CONDITION) for field, text in fields.items()}
    for name, fields in ACTION_TEXT.items()
}
RICH_ACTION_TEXT["ShiftTime"] |= {"where": RICH_CONDITION}
PROBE_TEXT = {
    "compare": {
        "column": "column to look at",
        "by": " | ".join(GROUPS) + "; user_id means bands of 1000",
        "where": RICH_CONDITION,
        "answer": "for each group: rows, the value now, the usual value in healthy data",
    },
    "sample": {
        "where": RICH_CONDITION,
        "count": f"1 to {MOST_ROWS}",
        "answer": "rows as they arrived",
    },
    "try_repair": {
        "plan": "list of actions",
        "answer": "on a copy of the held rows: share usable, the groups that still look most "
        "wrong, and clean: true or false",
    },
    "read_notes": {"answer": "the producer's change log, written by other people"},
    "recall": {"answer": "up to 3 past incidents that set off similar sensors"},
}


@dataclass(frozen=True)
class Suspect:
    name: str
    claim: str
    state: str
    because: tuple[str, ...] = ()


@dataclass(frozen=True)
class Test:
    __test__ = False  # not one for pytest

    id: str
    probe: Probe
    found: dict[str, Any]


@dataclass(frozen=True)
class Verdict:
    kind: str
    proposals: tuple[Proposal, ...] = ()
    cites: tuple[tuple[str, ...], ...] = ()  # test ids, one tuple for each proposal
    why: str = ""


@dataclass(frozen=True)
class Investigation:
    suspects: tuple[Suspect, ...]
    tests: tuple[Test, ...]  # includes those of an earlier investigation of the same incident
    verdict: Verdict
    tested: int  # new probes, or plans tried by a search
    broken: tuple[str, ...] = ()  # columns that the sensors named

    def to_json(self) -> dict[str, Any]:
        v = self.verdict
        return {
            "suspects": [asdict(s) for s in self.suspects],
            "tests": [test_to_json(t) for t in self.tests],
            "verdict": v.kind,
            "why": v.why,
            "proposals": [
                {"plan": plan_to_json(p.plan), "reason": p.reason, "cites": list(cites)}
                for p, cites in zip(v.proposals, v.cites, strict=False)
            ],
            "cites": sorted({name for cites in v.cites for name in cites}),
            "tested": self.tested,
        }


@dataclass(frozen=True)
class CheckedRow:
    """A row that an audit has looked up at the source."""

    arrived: Row
    repaired: Row | None
    source: Row
    again: bool = False  # a second copy of an event

    @property
    def right(self) -> bool:
        """Extra columns that a repair accepts are not at the source, so they can't be wrong."""
        if self.repaired is None or not self.source or self.again:
            return False
        return all(self.repaired.get(c) == value for c, value in self.source.items())


@dataclass(frozen=True)
class Failed:
    plan: Plan
    rows: tuple[CheckedRow, ...]


class Investigator(Protocol):
    label: str

    def investigate(self, desk: Desk, failed: Sequence[Failed] = ()) -> Investigation: ...


type Reply = Callable[[dict[str, Any]], str | None]


def test_to_json(test: Test) -> dict[str, Any]:
    return {"id": test.id, "probe": probe_to_json(test.probe), "found": test.found}


def hand_over(why: str) -> Verdict:
    return Verdict("hand_over", why=why)


def broken_columns(desk: Desk) -> tuple[str, ...]:
    return tuple(sorted({f.column for f in desk.findings}))


def transcript(
    desk: Desk,
    tests: Sequence[Test],
    suspects: Sequence[Suspect],
    failed: Sequence[Failed],
    rounds_left: int,
) -> dict[str, Any]:
    """Everything the one who answers may see, and all there is so far."""
    about = bundle(desk.findings, desk.rows, desk.k, desk.profile)
    return about | {
        "allowed_actions": RICH_ACTION_TEXT,
        "most_plans": MAX_PROPOSALS,
        "probes": PROBE_TEXT if rounds_left else {},
        "limits": {"rounds_left": rounds_left, "probes_in_a_round": MAX_PROBES},
        "suspects": [asdict(s) for s in suspects],
        "tests": [test_to_json(t) for t in tests],
        "failed_trials": [
            {
                "plan": plan_to_json(f.plan),
                "checked_rows": [
                    {
                        "arrived": r.arrived,
                        "after_the_repair": r.repaired,
                        "at_the_source": r.source,
                        **({"second_copy": True} if r.again else {}),
                    }
                    for r in f.rows[:FEEDBACK_ROWS]
                ],
            }
            for f in failed
        ],
        "answer_now": rounds_left == 0,
    }


def converse(
    desk: Desk,
    failed: Sequence[Failed],
    reply: Reply,
    label: str,
    rounds: int = MAX_ROUNDS,
    tests: Sequence[Test] = (),
    suspects: Sequence[Suspect] = (),
) -> Investigation:
    """Ask, test, ask again. Ends with a verdict, whatever comes back."""
    done, before = list(tests), len(tests)

    def end(verdict: Verdict) -> Investigation:
        tested = len(done) - before
        return Investigation(tuple(suspects), tuple(done), verdict, tested, broken_columns(desk))

    for rounds_left in range(rounds, -1, -1):
        raw = reply(transcript(desk, done, suspects, failed, rounds_left))
        if raw is None:
            return end(hand_over("There is no recorded answer for this step."))
        try:
            answer = read_json(raw)
            suspects = _suspects(answer) or suspects
            if "verdict" in answer:
                return end(without_failed(_verdict(answer, desk, label), failed))
            probes = answer.get("probes")
            if not isinstance(probes, list) or not probes:
                raise ValueError("it holds neither probes nor a verdict")
        except ValueError as problem:
            return end(hand_over(f"The answer was not valid: {problem}."))
        if rounds_left == 0:
            return end(hand_over("It asked for more tests than it may."))
        for given in probes[:MAX_PROBES]:
            done.append(_test(f"p{len(done) + 1}", given, desk))
    raise AssertionError("the last round always ends the loop")


def read_json(raw: str) -> dict[str, Any]:
    text = raw.strip()
    if text.startswith("```"):
        text = text.split("\n", 1)[-1].rsplit("```", 1)[0]
    try:
        answer = json.loads(text)
    except (ValueError, RecursionError):
        raise ValueError("it is not JSON") from None
    if not isinstance(answer, dict):
        raise ValueError("it is not a JSON object")
    return answer


def _test(name: str, given: Any, desk: Desk) -> Test:
    """A question that isn't allowed gets the reason as its answer, and still counts."""
    try:
        probe = probe_from_json(given, desk.columns)
        return Test(name, probe, desk.ask(probe))
    except BadProbe as problem:
        return Test(name, Probe("not_allowed", {}), {"error": str(problem)})


def _suspects(answer: dict[str, Any]) -> tuple[Suspect, ...]:
    given = answer.get("suspects")
    out = []
    for item in given if isinstance(given, list) else []:
        if not isinstance(item, dict) or item.get("state") not in STATES:
            continue
        because = item.get("because")
        ids = tuple(str(i) for i in because) if isinstance(because, list) else ()
        out.append(Suspect(str(item.get("name")), str(item.get("claim")), item["state"], ids))
    return tuple(out)


def _verdict(answer: dict[str, Any], desk: Desk, label: str) -> Verdict:
    kind, why = answer["verdict"], str(answer.get("why", ""))
    if kind not in VERDICTS:
        raise ValueError(f"there is no verdict {kind!r}")
    if kind == "hand_over":
        return Verdict(kind, cites=(_ids(answer),), why=why)
    if kind == "data_is_right":
        return Verdict(kind, (Proposal((), why, label),), (_ids(answer),), why)
    proposals, cites = [], []
    given = answer.get("proposals")
    for item in given[:MAX_PROPOSALS] if isinstance(given, list) else []:
        try:
            plan = plan_from_json(item["plan"], desk.columns)
        except (BadPlan, KeyError, TypeError):
            continue
        proposals.append(Proposal(plan, str(item.get("reason", "")), label))
        cites.append(_ids(item))
    if not proposals:
        raise ValueError("it holds no valid repair")
    return Verdict(kind, tuple(proposals), tuple(cites), why)


def _ids(item: dict[str, Any]) -> tuple[str, ...]:
    cites = item.get("cites")
    return tuple(str(i) for i in cites) if isinstance(cites, list) else ()


def without_failed(verdict: Verdict, failed: Sequence[Failed]) -> Verdict:
    """What a trial has rejected isn't tried twice."""
    if not verdict.proposals:
        return verdict
    tried = [f.plan for f in failed]
    left = [
        (p, c) for p, c in zip(verdict.proposals, verdict.cites, strict=True) if p.plan not in tried
    ]
    if not left:
        return hand_over("Every repair that it proposes has already failed a trial.")
    return Verdict(verdict.kind, tuple(p for p, _ in left), tuple(c for _, c in left), verdict.why)


def supported(investigation: Investigation, number: int = 0) -> bool:
    """Does the evidence that a verdict cites back it?"""
    verdict = investigation.verdict
    ids = verdict.cites[number] if number < len(verdict.cites) else ()
    cited = [t for t in investigation.tests if t.id in ids]
    names = {t.probe.name for t in cited}
    if verdict.kind == "data_is_right":
        return {"read_notes", "compare"} <= names
    if verdict.kind == "repair":
        wanted = plan_to_json(verdict.proposals[number].plan)
        return any(
            t.probe.name == "try_repair"
            and t.found["clean"]
            and _same_plan(t.probe.args["plan"], wanted)
            for t in cited
        )
    return any(
        (t.probe.name == "try_repair" and not t.found["clean"])
        or (t.probe.name == "compare" and t.probe.args["column"] in investigation.broken)
        for t in cited
    )


def _same_plan(a: list[dict[str, Any]], b: list[dict[str, Any]]) -> bool:
    """A condition that is left out is the same as null."""
    return [{"where": None} | x for x in a] == [{"where": None} | x for x in b]
