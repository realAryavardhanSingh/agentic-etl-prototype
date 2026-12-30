"""The questions an agent may ask about the held rows: typed, read-only and small."""

import math
from collections import Counter
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from agentic_etl.events import CONTRACT, Row, is_number
from agentic_etl.faults import Note
from agentic_etl.repairs import (
    KNOWN_COLUMNS,
    BadPlan,
    Condition,
    condition_from_json,
    plan_from_json,
)
from agentic_etl.sensors import Finding, Profile
from agentic_etl.slices import Measured, healthy_rows, look, measured, pick, stat

GROUPS = ("none", "device", "event_type", "user_id")
MOST_ROWS = 5
MOST_GROUPS = 10
LONGEST_TEXT = 80
FIELDS = {
    "compare": ("column", "by", "where"),
    "sample": ("where", "count"),
    "try_repair": ("plan",),
    "read_notes": (),
    "recall": (),
}
DEFAULTS = {"by": "none", "where": None, "count": MOST_ROWS}


class BadProbe(ValueError):
    """The question isn't one of those allowed."""


@dataclass(frozen=True)
class Probe:
    name: str
    args: dict[str, Any]


class Cases(Protocol):
    def recall(self, findings: Sequence[Finding]) -> Sequence[Any]: ...


def probe_from_json(data: Any, columns: Collection[str] = KNOWN_COLUMNS) -> Probe:
    """{"probe": "compare", "column": "amount", "by": "device", "where": null}"""
    if not isinstance(data, dict) or data.get("probe") not in tuple(FIELDS):
        raise BadProbe(f"a probe is an object whose 'probe' is one of {', '.join(FIELDS)}")
    name = data["probe"]
    given = {key: value for key, value in data.items() if key != "probe"}
    args = {field: given.pop(field, DEFAULTS.get(field)) for field in FIELDS[name]}
    if given:
        raise BadProbe(f"{name} doesn't take {', '.join(map(repr, given))}")
    _check(args, columns)
    return Probe(name, args)


def probe_to_json(probe: Probe) -> dict[str, Any]:
    return {"probe": probe.name, **probe.args}


def _check(args: dict[str, Any], columns: Collection[str]) -> None:
    try:
        if "where" in args:
            condition_from_json(args["where"], columns)
        if "plan" in args:
            plan_from_json(args["plan"], columns)
    except BadPlan as problem:
        raise BadProbe(str(problem)) from None
    if "by" in args and args["by"] not in GROUPS:
        raise BadProbe(f"'by' is one of {', '.join(GROUPS)}")
    if "column" in args and args["column"] not in (*columns,):
        raise BadProbe(f"there is no column {cut(args['column'])!r}")
    if "count" in args and (type(args["count"]) is not int or not 1 <= args["count"] <= MOST_ROWS):
        raise BadProbe(f"'count' goes from 1 to {MOST_ROWS}")


class Desk:
    """Answers probes about the rows of one held batch."""

    def __init__(
        self,
        rows: Sequence[Row],
        k: int,
        profile: Profile,
        findings: Sequence[Finding],
        notes: Sequence[Note] = (),
        cases: Cases | None = None,
        ids: Collection[object] = frozenset(),
    ) -> None:
        self.rows, self.k, self.profile = rows, k, profile
        self.findings, self.notes, self.cases, self.ids = findings, notes, cases, ids
        self.columns = {*CONTRACT.columns, *(c for row in rows for c in row)}

    def ask(self, probe: Probe) -> dict[str, Any]:
        given = probe_from_json(probe_to_json(probe), self.columns).args
        match probe.name:
            case "compare":
                where = condition_from_json(given["where"], self.columns)
                return self._compare(given["column"], given["by"], where)
            case "sample":
                where = condition_from_json(given["where"], self.columns)
                found = [r for r in self.rows if where is None or where.holds(r)]
                rows = [{cut(c): cut(v) for c, v in r.items()} for r in found[: given["count"]]]
                return {"rows": rows, "matching": len(found)}
            case "try_repair":
                return self._try(given["plan"])
            case "read_notes":
                return {
                    "from": "the producer's change log, written by other people",
                    "notes": [
                        {"day": n.day, "author": cut(n.author), "text": n.text[:300]}
                        for n in self.notes
                    ],
                }
            case _:
                cases = self.cases.recall(self.findings) if self.cases else ()
                return {"cases": [case.to_json() for case in cases]}

    def _try(self, plan: Any) -> dict[str, Any]:
        seen = look(plan_from_json(plan, self.columns), self.rows, self.k, self.profile, self.ids)
        return {
            "usable": short(seen.usable),
            "still_off": [
                {
                    "group": str(o.where) if o.where else "all rows",
                    "column": o.column,
                    "now": short(o.now),
                    "healthy": short(o.healthy),
                }
                for o in seen.off[:5]
            ],
            "clean": seen.clean,
        }

    def _compare(self, column: str, by: str, where: Condition | None) -> dict[str, Any]:
        now = _grouped(pick(measured(self.rows, self.k), where), by)
        usual = _grouped(pick(healthy_rows(), where), by)
        names = sorted(now, key=lambda name: (-len(now[name]) if by != "user_id" else 0, name))
        measure, describe = self._measure(column)
        groups = []
        for name in names[:MOST_GROUPS]:
            group = {"group": name, "rows": len(now[name])}
            groups.append(group | describe(now[name], usual.get(name, [])))
        return {"column": column, "measure": measure, "groups": groups}

    def _measure(self, column: str):
        if column == "event_timestamp":
            return "hours from the event to its arrival", _hours
        if column == "amount" or self._mostly_numbers(column):
            return "typical value", lambda now, usual: _typical(now, usual, column)
        return "share of rows", lambda now, usual: _shares(now, usual, column)

    def _mostly_numbers(self, column: str) -> bool:
        return 2 * sum(is_number(r.get(column)) for r in self.rows) > len(self.rows)


def _grouped(rows: Sequence[Measured], by: str) -> dict[str, list[Measured]]:
    groups: dict[str, list[Measured]] = {}
    for row in rows:
        groups.setdefault(_group(row[0], by), []).append(row)
    return groups


def _group(row: Row, by: str) -> str:
    if by == "none":
        return "all rows"
    value = row.get(by)
    if by != "user_id":
        return str(cut(value))
    if not is_number(value) or not 1000 <= value <= 9999:  # ty: ignore
        return "other"
    low = int(value) // 1000 * 1000  # ty: ignore
    return f"{low} to {low + 999}"


def _hours(now: Sequence[Measured], usual: Sequence[Measured]) -> dict[str, Any]:
    a, b = stat(now).lag, stat(usual).lag
    if not a.count or not b.count:
        return {"now": None, "healthy": None, "difference": None}
    hours = [short(x / 3600) for x in (a.mean, b.mean, a.mean - b.mean)]
    return dict(zip(("now", "healthy", "difference"), hours, strict=True))


def _typical(now: Sequence[Measured], usual: Sequence[Measured], column: str) -> dict[str, Any]:
    a, b = _middle(now, column), _middle(usual, column)
    return {
        "now": short(a),
        "healthy": short(b),
        "ratio": short(a / b) if a is not None and b else None,
        "without_a_number": sum(not is_number(r.get(column)) for r, _, _ in now),
    }


def _middle(rows: Sequence[Measured], column: str) -> float | None:
    logs = [math.log(v) for r, _, _ in rows if is_number(v := r.get(column)) and v > 0]  # ty: ignore
    return math.exp(math.fsum(logs) / len(logs)) if logs else None


def _shares(now: Sequence[Measured], usual: Sequence[Measured], column: str) -> dict[str, Any]:
    def shares(rows: Sequence[Measured]) -> dict[str, Any]:
        counts = Counter(str(cut(r.get(column))) for r, _, _ in rows if column in r)
        return {name: short(n / len(rows)) for name, n in counts.most_common(6)}

    return {"now": shares(now), "healthy": shares(usual)}


def short(value: float | None) -> float | None:
    return None if value is None else float(f"{value:.4g}")


def cut(value: object) -> object:
    """Text from the data can be anything, so it is kept short."""
    if value is None or isinstance(value, bool | int | float):
        return value
    text = str(value)
    return text if len(text) <= LONGEST_TEXT else text[: LONGEST_TEXT - 1] + "…"
