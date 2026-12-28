"""An opponent with no AI: a beam search over repair plans.

Statistics of 32 slices of the rows suggest the next actions. A plan is scored by how far the
repaired rows still are from healthy ones, plus a price for held rows and for longer plans.
The search never fills in values: a made-up value can only be right by chance.
"""

import dataclasses
import heapq
import math
import re
from collections import Counter
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass

from agentic_etl.desk import Desk, Probe
from agentic_etl.events import CONTRACT, Row, is_missing, is_number, parse_time
from agentic_etl.investigation import (
    CheckedRow,
    Failed,
    Investigation,
    Test,
    Verdict,
    broken_columns,
    hand_over,
    without_failed,
)
from agentic_etl.proposers import MAX_PROPOSALS, Proposal
from agentic_etl.repairs import (
    MONEY,
    Action,
    AddColumn,
    CastColumn,
    Dedup,
    MapEnum,
    Plan,
    Quarantine,
    RenameColumn,
    ScaleColumn,
    ShiftTime,
    SwapColumns,
    Where,
    allowed_columns,
    apply_each,
    apply_plan,
    plan_to_json,
)
from agentic_etl.sensors import LABELS, label_shares, repeats
from agentic_etl.slices import FEWEST, LIMIT, SLICES, healthy_stat, look, slice_stats

SEARCH = "Search, no AI"
NOTICED = 3.5  # standard errors from which a deviation costs something
HELD = 100  # price of holding every row
ACTION = 6  # price of an action
REPEATED = 1000  # price if every row were a repeat
USELESS = 1e6
ROUND_NUMBERS = (10, 100, 1000, 0.1, 0.01, 0.001, 2, 3, 4, 5, 0.5, 0.25, 0.2)
NEAR = 0.15  # on a log scale
MOST_DEEPENED = 400


@dataclass(frozen=True)
class Scored:
    score: float
    plan: Plan


class SearchInvestigator:
    label = SEARCH

    def __init__(
        self, width: int = 3, depth: int = 3, use_notes: bool = False, deepen: bool = False
    ) -> None:
        self.width, self.depth = width, depth
        self.use_notes, self.deepen = use_notes, deepen

    def investigate(self, desk: Desk, failed: Sequence[Failed] = ()) -> Investigation:
        checked = [row for f in failed for row in f.rows]
        extra = numbers_in_notes(desk) if self.use_notes else []
        search = _Search(desk, extra, exact_factors(checked))
        remembered = search.remembered([f.plan for f in failed])
        if remembered:
            found = [remembered]
        else:
            found = search.deepen(self.depth) if self.deepen else search.beam(self)
        plans = [s.plan for s in found if s.score < USELESS]
        if checked:
            plans = _that_fit(plans, checked)
        return self._answer(desk, plans[:MAX_PROPOSALS], failed, search.tested)

    def _answer(
        self, desk: Desk, plans: Sequence[Plan], failed: Sequence[Failed], tested: int
    ) -> Investigation:
        tests = []
        for i, plan in enumerate(plans, 1):
            probe = Probe("try_repair", {"plan": plan_to_json(plan)})
            tests.append(Test(f"p{i}", probe, desk.ask(probe)))
        reason = "scored best among the plans it tried"
        verdict = Verdict(
            "repair",
            tuple(Proposal(plan, reason, SEARCH) for plan in plans),
            tuple((t.id,) for t in tests),
            reason,
        )
        verdict = without_failed(verdict, failed) if plans else hand_over("No plan fits the rows.")
        return Investigation((), tuple(tests), verdict, tested, broken_columns(desk))


class _Search:
    def __init__(self, desk: Desk, noted: Sequence[float], exact: Sequence[float]) -> None:
        self.desk, self.known, self.exact = desk, (*exact, *noted, *ROUND_NUMBERS), exact
        self.seen: dict[str, Scored] = {}

    @property
    def tested(self) -> int:
        return len(self.seen)

    def score(self, plan: Plan) -> Scored:
        key = repr(plan)
        if key not in self.seen:
            self.seen[key] = Scored(self._score(plan), plan)
        return self.seen[key]

    def _score(self, plan: Plan) -> float:
        d = self.desk
        found = look(plan, d.rows, d.k, d.profile, d.ids, NOTICED)
        if found.usable < 0.5:
            return USELESS
        misfit = sum(
            REPEATED * o.now if o.column == "event_id" else o.z - NOTICED for o in found.off
        )
        return misfit + HELD * (1 - found.usable) + ACTION * len(plan)

    def remembered(self, failed: Sequence[Plan]) -> Scored | None:
        """The repair of a similar incident, if the held rows look healthy after it."""
        for case in self.desk.cases.recall(self.desk.findings) if self.desk.cases else ():
            if case.plan in failed:
                continue
            scored = self.score(case.plan)
            d = self.desk
            if look(case.plan, d.rows, d.k, d.profile, d.ids).clean:
                return scored
        return None

    def beam(self, how: SearchInvestigator) -> list[Scored]:
        best = self.score(())
        front = [best]
        for _ in range(how.depth):
            longer = [self.score((*s.plan, m)) for s in front for m in self.moves(s.plan)]
            front = _best(longer, how.width)
            if not front or front[0].score >= best.score:
                break
            best = front[0]
        return self._ranked()

    def deepen(self, depth: int) -> list[Scored]:
        """Every plan of one action, then every plan of two, for as long as that helps."""
        layer, best = [self.score(())], math.inf
        while layer and min(s.score for s in layer) < best and self.tested <= MOST_DEEPENED:
            best = min(s.score for s in layer)
            if len(layer[0].plan) == depth:
                break
            layer = [self.score((*s.plan, m)) for s in layer for m in self.moves(s.plan)]
        return self._ranked()

    def _ranked(self) -> list[Scored]:
        return _best(self.seen.values(), len(self.seen))

    def moves(self, plan: Plan) -> list[Action]:
        """Next actions, suggested by the rows as they look after this plan."""
        rows, _ = apply_plan(plan, list(self.desk.rows), self.desk.ids)
        if not rows:
            return []
        found = [*_column_moves(rows, plan), *_amount_moves(rows), *_label_moves(self.desk, rows)]
        if repeats(rows):
            found.append(Dedup("event_id"))
        for where, now in slice_stats(rows, self.desk.k).items():
            usual = healthy_stat(where)
            if now.amount.count >= FEWEST:
                gap = now.amount.mean - usual.amount.mean
                if abs(gap) * math.sqrt(now.amount.count) > LIMIT * usual.amount.spread:
                    factors = dict.fromkeys((self.near(math.exp(-gap)), *self.exact))
                    found += [ScaleColumn("amount", factor, where) for factor in factors]
            if now.lag.count >= FEWEST:
                hours = round((now.lag.mean - usual.lag.mean) / 3600)
                if hours:
                    found.append(ShiftTime("event_timestamp", hours, where))
        return found

    def near(self, factor: float) -> float:
        """The closest known number, if one is close. Otherwise two digits."""
        closest = min(self.known, key=lambda f: abs(math.log(factor / f)))
        if abs(math.log(factor / closest)) < NEAR:
            return closest
        return float(f"{factor:.2g}")


def _best(plans: Iterable[Scored], count: int) -> list[Scored]:
    return heapq.nsmallest(count, plans, key=lambda s: (s.score, len(s.plan), repr(s.plan)))


def _column_moves(rows: Sequence[Row], plan: Plan) -> Iterator[Action]:
    there = sorted({c for row in rows for c in row})
    gone = [c for c in CONTRACT.columns if c not in there]
    for column in there:
        if column not in CONTRACT.columns and column not in allowed_columns(plan):
            yield AddColumn(column)
            yield from (RenameColumn(column, old) for old in gone)
    if sum(isinstance(row.get("user_id"), float) for row in rows) > len(rows) / 10:
        yield SwapColumns("user_id", "amount")


def _amount_moves(rows: Sequence[Row]) -> Iterator[Action]:
    amounts = [row["amount"] for row in rows if "amount" in row]
    if any(isinstance(a, str) and MONEY.fullmatch(a) for a in amounts):
        yield CastColumn("amount", "strip_currency")
    if any(not is_missing(a) and not is_number(a) for a in amounts):
        yield Quarantine(Where("amount", "not_number"))
    if any(is_missing(a) for a in amounts):
        yield Quarantine(Where("amount", "missing"))


def _label_moves(desk: Desk, rows: Sequence[Row]) -> Iterator[Action]:
    for column in LABELS:
        usual, now = desk.profile.shares[column], label_shares(rows, column)
        for new in (name for name in now if name not in usual):
            yield from (MapEnum(column, {new: old}) for old in usual if old not in now)
        moved = [name for name in usual if abs(usual[name] - now.get(name, 0.0)) > 0.1]
        if len(moved) == 2:
            a, b = moved
            yield MapEnum(column, {a: b, b: a})


def numbers_in_notes(desk: Desk) -> list[float]:
    found = [float(n) for note in desk.notes for n in re.findall(r"\d+(?:\.\d+)?", note.text)]
    return [f for x in found if x > 0 for f in (x, 1 / x)]


# --- learning from rows that were checked ------------------------------------------


def _that_fit(plans: Sequence[Plan], checked: Sequence[CheckedRow]) -> list[Plan]:
    """Without the plans that get a checked row wrong. Those that bring most back come first."""
    arrived = [row.arrived for row in checked]
    good = []
    for number, plan in enumerate(plans):
        back = 0
        for new, row in zip(apply_each(plan, arrived, ()), checked, strict=True):
            if new is None:
                continue
            if new != _expected(plan, row):
                break
            back += 1
        else:
            if back:
                good.append((-back, len(plan), number, plan))
    return [plan for *_, plan in sorted(good, key=lambda g: g[:3])]


def _expected(plan: Plan, row: CheckedRow) -> Row:
    """An accepted extra column is not at the source, so it can't be wrong."""
    extra = {c: row.arrived.get(c) for c in allowed_columns(plan) if c not in row.source}
    return row.source | extra


def _amount(row: Row) -> float | None:
    value = row.get("amount")
    if isinstance(value, str) and (text := MONEY.fullmatch(value)):
        value = float(text[1])
    return value if is_number(value) and value > 0 else None  # ty: ignore


def exact_factors(checked: Sequence[CheckedRow]) -> list[float]:
    """The factors between arrival and source that explain at least two rows to the cent."""
    pairs = [
        (a, b)
        for row in checked
        if (a := _amount(row.arrived)) and (b := _amount(row.source)) and a != b
    ]
    votes: Counter[float] = Counter()
    for a, b in pairs:
        for factor in {float(f"{b / a:.4g}"), 1 / float(f"{a / b:.4g}")}:
            votes[factor] = sum(round(x * factor, 2) == y for x, y in pairs)
    ranked = sorted(votes, key=lambda f: (-votes[f], min(len(f"{f:.6g}"), len(f"{1 / f:.6g}")), f))
    return [factor for factor in ranked[:3] if votes[factor] >= 2]


def fit_rows(rows: Sequence[CheckedRow]) -> Plan | None:
    """The shortest plan of at most two actions that turns every checked row into the row at
    the source. None if there is none."""
    first: Plan = (Dedup("event_id"),) if any(row.again for row in rows) else ()
    rows = [row for row in rows if row.source and not row.again]
    if len(rows) < 2:
        return None
    front: list[Plan] = [()]
    for depth in range(3):
        for plan in front:
            if _cells_right(plan, rows) == _all_cells(rows):
                return first + plan
        if depth < 2:
            longer = [(*plan, m) for plan in front for m in _row_moves(plan, rows)]
            ranked = sorted(longer, key=lambda plan: -_cells_right(plan, rows))
            front = ranked[:FRONT]
    return None


FRONT = 8


def _all_cells(rows: Sequence[CheckedRow]) -> int:
    return sum(len(row.source) for row in rows)


def _cells_right(plan: Plan, rows: Sequence[CheckedRow]) -> int:
    total = 0
    for new, row in zip(apply_each(plan, [r.arrived for r in rows], ()), rows, strict=True):
        if new is None:
            continue
        extra = [c for c in new if c not in row.source and c not in allowed_columns(plan)]
        total += sum(new.get(c) == v for c, v in row.source.items()) - len(extra)
    return total


def _row_moves(plan: Plan, rows: Sequence[CheckedRow]) -> Iterator[Action]:
    """Actions that would mend at least one of the checked rows."""
    now = [
        dataclasses.replace(row, arrived=new)
        for new, row in zip(apply_each(plan, [r.arrived for r in rows], ()), rows, strict=True)
        if new is not None
    ]
    arrived = [row.arrived for row in now]
    yield from (a for a in _column_moves(arrived, plan) if not isinstance(a, SwapColumns))
    if any(isinstance(row.get("user_id"), float) for row in arrived):
        yield SwapColumns("user_id", "amount")
    if any(isinstance(a := row.get("amount"), str) and MONEY.fullmatch(a) for row in arrived):
        yield CastColumn("amount", "strip_currency")
    for column in LABELS:
        pairs = {str(r.arrived.get(column)): str(r.source[column]) for r in now}
        if names := {old: new for old, new in sorted(pairs.items()) if old != new}:
            yield MapEnum(column, names)
    for factor in exact_factors(now):
        yield from (ScaleColumn("amount", factor, where) for where in SLICES)
    for hours in sorted({h for row in now if (h := _hours_off(row))}):
        yield from (ShiftTime("event_timestamp", hours, where) for where in SLICES)


def _hours_off(row: CheckedRow) -> int:
    arrived, source = row.arrived.get("event_timestamp"), row.source["event_timestamp"]
    a = parse_time(arrived) if isinstance(arrived, str) else None
    b = parse_time(source) if isinstance(source, str) else None
    if a is None or b is None or a.tzinfo is not None:
        return 0
    return round((b - a).total_seconds() / 3600)
