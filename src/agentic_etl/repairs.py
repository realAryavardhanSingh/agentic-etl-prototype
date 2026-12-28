"""Typed repairs. A plan is a short list of actions, never code.

Each action has a precondition per row. A row that fails it goes to quarantine
instead of being guessed at.
"""

import dataclasses
import re
from collections.abc import Collection, Iterable
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from agentic_etl.events import (
    COLUMNS,
    CONTRACT,
    DEVICES,
    EVENT_TYPES,
    Row,
    is_missing,
    is_number,
    parse_time,
    same_row,
    true_batch,
)

if TYPE_CHECKING:
    from agentic_etl.faults import Fault

KNOWN_COLUMNS = frozenset(COLUMNS) | {"total_amount", "marketing_campaign"}
ALLOWED_VALUES = {"event_type": EVENT_TYPES, "device": DEVICES}
MAX_ACTIONS = 4
MONEY = re.compile(r"\s*\$?\s*([0-9]{1,12}(?:\.[0-9]{1,6})?)\s*")


class BadPlan(ValueError):
    """The proposal isn't a valid plan."""


@dataclass(frozen=True)
class Where:
    col: str
    op: str  # "==", ">", "missing" or "not_number"
    value: Any = None

    def holds(self, row: Row) -> bool:
        value = row.get(self.col)
        match self.op:
            case "==":
                return value == self.value
            case ">":
                return is_number(value) and value > self.value
            case "missing":
                return is_missing(value)
            case _:
                return not is_missing(value) and not is_number(value)

    def __str__(self) -> str:
        match self.op:
            case "==":
                return f"{self.col} is {self.value}"
            case ">":
                return f"{self.col} is above {self.value}"
            case "missing":
                return f"{self.col} is missing"
            case _:
                return f"{self.col} is not a number"


class Action:
    """Changes a row in place. Returns False if the row fails the precondition."""

    def apply(self, row: Row) -> bool:
        raise NotImplementedError


@dataclass(frozen=True)
class RenameColumn(Action):
    old: str
    new: str

    def apply(self, row: Row) -> bool:
        if self.old not in row or self.new in row:
            return False
        row[self.new] = row.pop(self.old)
        return True

    def __str__(self) -> str:
        return f"rename {self.old} to {self.new}"


@dataclass(frozen=True)
class CastColumn(Action):
    col: str
    how: str  # "strip_currency" or "strip_currency_int"

    def apply(self, row: Row) -> bool:
        text = row.get(self.col)
        found = MONEY.fullmatch(text) if isinstance(text, str) else None
        if not found:
            return False
        value = float(found[1])
        row[self.col] = float(int(value)) if self.how == "strip_currency_int" else value
        return True

    def __str__(self) -> str:
        cut = " and drop the cents" if self.how == "strip_currency_int" else ""
        return f"read {self.col} as money text{cut}"


@dataclass(frozen=True)
class ScaleColumn(Action):
    col: str
    factor: float
    where: Where | None

    def apply(self, row: Row) -> bool:
        if self.where and not self.where.holds(row):
            return True
        value = row.get(self.col)
        if not is_number(value):
            return False
        scaled = value * self.factor  # ty: ignore[unsupported-operator]
        if not is_number(scaled):
            return False
        row[self.col] = round(scaled) if self.col == "user_id" else round(scaled, 2)
        return True

    def __str__(self) -> str:
        return f"multiply {self.col} by {self.factor:g}" + (
            f" where {self.where}" if self.where else ""
        )


@dataclass(frozen=True)
class AddColumn(Action):
    """Accept a column as part of the table. Rows without it get an empty value."""

    col: str

    def apply(self, row: Row) -> bool:
        row.setdefault(self.col, None)
        return True

    def __str__(self) -> str:
        return f"accept the column {self.col}"


@dataclass(frozen=True)
class MapEnum(Action):
    col: str
    mapping: dict[str, str]

    def apply(self, row: Row) -> bool:
        value = row.get(self.col)
        if not isinstance(value, str):
            return False
        if value in self.mapping:
            row[self.col] = self.mapping[value]
            return True
        return value in ALLOWED_VALUES.get(self.col, (value,))

    def __str__(self) -> str:
        pairs = ", ".join(f"{a} to {b}" for a, b in self.mapping.items())
        return f"relabel {self.col}: {pairs}"


@dataclass(frozen=True)
class SwapColumns(Action):
    a: str
    b: str

    def apply(self, row: Row) -> bool:
        if self.a not in row or self.b not in row:
            return False
        row[self.a], row[self.b] = row[self.b], row[self.a]
        # user_id is a whole number at the source, so anything else was not swapped
        return not {self.a, self.b} & {"user_id"} or isinstance(row["user_id"], int)

    def __str__(self) -> str:
        return f"swap {self.a} and {self.b}"


@dataclass(frozen=True)
class ShiftTime(Action):
    col: str
    hours: float

    def apply(self, row: Row) -> bool:
        text = row.get(self.col)
        at = parse_time(text) if isinstance(text, str) else None
        if at is None:
            return False
        try:
            row[self.col] = (at + timedelta(hours=self.hours)).isoformat(timespec="milliseconds")
        except OverflowError:
            return False
        return True

    def __str__(self) -> str:
        return f"move {self.col} by {self.hours:+g} hours"


@dataclass(frozen=True)
class FillMissing(Action):
    """Writes a value where there is none, or where text stands in a number's place."""

    col: str
    value: Any

    def apply(self, row: Row) -> bool:
        value = row.get(self.col)
        if is_missing(value) or (is_number(self.value) and not is_number(value)):
            row[self.col] = self.value
        return True

    def __str__(self) -> str:
        return f"fill missing {self.col} with {self.value}"


@dataclass(frozen=True)
class Dedup(Action):
    key: str

    def __str__(self) -> str:
        return f"keep one row for each {self.key}"


@dataclass(frozen=True)
class Quarantine(Action):
    where: Where

    def apply(self, row: Row) -> bool:
        return not self.where.holds(row)

    def __str__(self) -> str:
        return f"hold back rows where {self.where}"


type Plan = tuple[Action, ...]

ACTIONS: dict[str, type] = {
    c.__name__: c
    for c in (
        RenameColumn,
        CastColumn,
        ScaleColumn,
        AddColumn,
        MapEnum,
        SwapColumns,
        ShiftTime,
        FillMissing,
        Dedup,
        Quarantine,
    )
}


def describe(plan: Plan) -> str:
    return ", then ".join(map(str, plan)) or "leave the data as it is"


def allowed_columns(plan: Plan) -> frozenset[str]:
    return frozenset(a.col for a in plan if isinstance(a, AddColumn))


def apply_each(plan: Plan, rows: Iterable[Row], seen_ids: Collection[object]) -> list[Row | None]:
    """The repaired form of each row, or None where a precondition failed."""
    seen: dict[int, set[object]] = {
        i: set(seen_ids) if a.key == "event_id" else set()
        for i, a in enumerate(plan)
        if isinstance(a, Dedup)
    }
    out: list[Row | None] = []
    for original in rows:
        row: Row | None = dict(original)
        for i, action in enumerate(plan):
            if isinstance(action, Dedup):
                key = _hashable(row.get(action.key))
                keep = key is not None and key not in seen[i]
                seen[i].add(key)
            else:
                keep = action.apply(row)
            if not keep:
                row = None
                break
        out.append(row)
    return out


def _hashable(value: object) -> object:
    return value if isinstance(value, str | int | float) else None


def apply_plan(
    plan: Plan, rows: list[Row], seen_ids: Collection[object]
) -> tuple[list[Row], list[Row]]:
    """Repaired rows, and the untouched originals of those that go to quarantine."""
    each = apply_each(plan, rows, seen_ids)
    repaired = [new for new in each if new is not None]
    held = [old for old, new in zip(rows, each, strict=True) if new is None]
    return repaired, held


def measure(plan: Plan, fault: "Fault", seed: str, rows: int) -> tuple[float, float]:
    """On generated rows: the share that comes out repaired and meeting the contract,
    and the share of those that is wrong. A second copy of an event counts as wrong."""
    from agentic_etl.faults import broken_batch

    true_rows = true_batch(seed, 0, rows)
    truth = {row["event_id"]: row for row in true_rows}
    broken = broken_batch(fault, true_rows, seed)
    allowed = allowed_columns(plan)
    usable = [r for r in apply_plan(plan, broken, set())[0] if not CONTRACT.violations(r, allowed)]
    seen: set[object] = set()
    wrong = 0
    for row in usable:
        wrong += row["event_id"] in seen or not (
            row["event_id"] in truth and same_row(row, truth[row["event_id"]])
        )
        seen.add(row["event_id"])
    return len(usable) / len(broken), wrong / len(usable) if usable else 0.0


def plan_to_json(plan: Plan) -> list[dict[str, Any]]:
    return [
        {"action": type(a).__name__, **dataclasses.asdict(a)}  # ty: ignore[invalid-argument-type]
        for a in plan
    ]


def plan_from_json(data: Any, columns: Collection[str] = KNOWN_COLUMNS) -> Plan:
    if not isinstance(data, list):
        raise BadPlan("a plan is a list of actions")
    if len(data) > MAX_ACTIONS:
        raise BadPlan(f"a plan has at most {MAX_ACTIONS} actions")
    return tuple(_action(item, columns) for item in data)


def _action(item: Any, columns: Collection[str]) -> Action:
    if not isinstance(item, dict) or not isinstance(item.get("action"), str):
        raise BadPlan("an action is an object with an 'action' name")
    kind = ACTIONS.get(item["action"])
    if kind is None:
        raise BadPlan(f"unknown action {item['action']!r}")
    fields = {k: v for k, v in item.items() if k != "action"}
    _same_fields(kind, fields)
    if kind is Quarantine and fields["where"] is None:
        raise BadPlan("Quarantine needs a condition")
    return kind(**{name: _field(name, value, columns) for name, value in fields.items()})


def _same_fields(kind: type, given: dict[str, Any]) -> None:
    wanted = {f.name for f in dataclasses.fields(kind)}  # ty: ignore[invalid-argument-type]
    if wanted != set(given):
        raise BadPlan(f"{kind.__name__} takes exactly {sorted(wanted)}, not {sorted(given)}")


def _field(name: str, value: Any, columns: Collection[str]) -> Any:
    match name:
        case "old" | "new" | "col" | "a" | "b" | "key":
            valid = isinstance(value, str) and value in columns
        case "how":
            valid = value in ("strip_currency", "strip_currency_int")
        case "factor":
            valid = is_number(value) and value != 0
        case "hours":
            valid = is_number(value) and abs(value) <= 10_000
        case "value":
            valid = is_number(value) or isinstance(value, str)
        case "mapping":
            valid = isinstance(value, dict) and bool(value)
            valid = valid and all(isinstance(x, str) for kv in value.items() for x in kv)
        case _:
            # only ScaleColumn may leave the condition out, and it says so with null
            return _where(value, columns)
    if not valid:
        raise BadPlan(f"{value!r} is not a valid {name}")
    return value


def _where(value: Any, columns: Collection[str]) -> Where | None:
    if value is None:
        return None
    if not isinstance(value, dict):
        raise BadPlan("a condition is an object or null")
    _same_fields(Where, value)
    operand = value["value"]
    valid = {
        "==": is_number(operand) or isinstance(operand, str),
        ">": is_number(operand),
        "missing": operand is None,
        "not_number": operand is None,
    }.get(value["op"] if isinstance(value["op"], str) else "", False)
    if not valid:
        raise BadPlan(f"{value!r} is not a valid condition")
    return Where(_field("col", value["col"], columns), value["op"], operand)
