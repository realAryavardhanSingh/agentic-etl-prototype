"""Which part of the rows looks wrong? Numbers for 32 simple groups, against healthy ones."""

import math
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from functools import lru_cache

from agentic_etl.events import (
    CONTRACT,
    DEVICES,
    EVENT_TYPES,
    Row,
    arrival,
    is_number,
    parse_time,
    true_batch,
)
from agentic_etl.repairs import Both, Condition, Plan, Where, allowed_columns, apply_plan
from agentic_etl.sensors import LABELS, PROFILE_BATCHES, Profile, label_shares, repeats

CUTS = range(2000, 10_000, 1000)
LIMIT = 4.0  # standard errors
FEWEST = 8  # rows behind a number

_DEVICES = tuple(Where("device", "==", name) for name in DEVICES)
_TYPES = tuple(Where("event_type", "==", name) for name in EVENT_TYPES)
SLICES: tuple[Condition | None, ...] = (
    None,
    *_DEVICES,
    *_TYPES,
    *(Where("user_id", "<", cut) for cut in CUTS),
    *(Where("user_id", ">", cut - 1) for cut in CUTS),
    *(Both(device, kind) for device in _DEVICES for kind in _TYPES),
)


@dataclass(frozen=True)
class Numbers:
    count: int
    mean: float
    spread: float


@dataclass(frozen=True)
class SliceStat:
    rows: int
    amount: Numbers  # of the logarithm
    lag: Numbers  # seconds from the event to its arrival


@dataclass(frozen=True)
class Off:
    """A group of rows that doesn't look healthy, and by how many standard errors."""

    where: Condition | None
    column: str
    now: float
    healthy: float
    z: float


@dataclass(frozen=True)
class Look:
    """What the rows look like after a repair on a copy."""

    usable: float
    off: list[Off]

    @property
    def clean(self) -> bool:
        return self.usable >= 0.5 and all(o.z <= LIMIT for o in self.off)


def numbers(values: Sequence[float]) -> Numbers:
    if not values:
        return Numbers(0, 0.0, 0.0)
    mean = math.fsum(values) / len(values)
    spread = math.sqrt(math.fsum((v - mean) ** 2 for v in values) / len(values))
    return Numbers(len(values), mean, spread)


type Measured = tuple[Row, float | None, float | None]  # row, log of the amount, lag


def measured(rows: Sequence[Row], k: int) -> list[Measured]:
    out: list[Measured] = []
    for row in rows:
        amount, time = row.get("amount"), row.get("event_timestamp")
        at = parse_time(time) if isinstance(time, str) else None
        out.append(
            (
                row,
                math.log(amount) if is_number(amount) and amount > 0 else None,  # ty: ignore
                (arrival(k) - at).total_seconds() if at and at.tzinfo is None else None,
            )
        )
    return out


def stat(rows: Sequence[Measured]) -> SliceStat:
    return SliceStat(
        len(rows),
        numbers([a for _, a, _ in rows if a is not None]),
        numbers([lag for _, _, lag in rows if lag is not None]),
    )


def pick(rows: Sequence[Measured], where: Condition | None) -> Sequence[Measured]:
    return rows if where is None else [r for r in rows if where.holds(r[0])]


@lru_cache(20_000, typed=True)
def _slices_of(device: object, event_type: object, user_id: object) -> tuple[int, ...]:
    """Numbers of the slices that such a row is in. A search asks for the same rows often."""
    row = {"device": device, "event_type": event_type, "user_id": user_id}
    return tuple(i for i, where in enumerate(SLICES) if where is None or where.holds(row))


def slice_stats(rows: Sequence[Row], k: int) -> dict[Condition | None, SliceStat]:
    parts: list[list[Measured]] = [[] for _ in SLICES]
    for one in measured(rows, k):
        row = one[0]
        for i in _slices_of(row.get("device"), row.get("event_type"), row.get("user_id")):
            parts[i].append(one)
    return {where: stat(part) for where, part in zip(SLICES, parts, strict=True)}


@lru_cache(1)
def healthy_rows() -> list[Measured]:
    """The same batches that the profile is learned from."""
    return [r for k in range(PROFILE_BATCHES) for r in measured(true_batch("profile", k, 500), k)]


@lru_cache(256)
def healthy_stat(where: Condition | None) -> SliceStat:
    return stat(pick(healthy_rows(), where))


def look(
    plan: Plan,
    rows: Sequence[Row],
    k: int,
    profile: Profile,
    ids: Collection[object] = (),
    limit: float = LIMIT,
) -> Look:
    repaired, _ = apply_plan(plan, list(rows), ids)
    allowed = allowed_columns(plan)
    usable = [r for r in repaired if not CONTRACT.violations(r, allowed)]
    off = _off(usable, k, profile) if usable else []
    worst_first = sorted((o for o in off if o.z > limit), key=lambda o: -o.z)
    return Look(len(usable) / len(rows), worst_first)


def still_off(plan: Plan, rows: Sequence[Row], k: int, profile: Profile) -> list[Off]:
    return look(plan, rows, k, profile).off


def _off(rows: Sequence[Row], k: int, profile: Profile) -> list[Off]:
    out = []
    for where, now in slice_stats(rows, k).items():
        usual = healthy_stat(where)
        a, b = now.amount, usual.amount
        if a.count >= FEWEST:
            z = abs(a.mean - b.mean) / (b.spread / math.sqrt(a.count))
            out.append(Off(where, "amount", math.exp(a.mean), math.exp(b.mean), z))
            z = abs(a.spread / b.spread - 1) * math.sqrt(2 * a.count)
            out.append(Off(where, "spread of amount", a.spread, b.spread, z))
        a, b = now.lag, usual.lag
        if a.count >= FEWEST:
            z = abs(a.mean - b.mean) / (b.spread / math.sqrt(a.count))
            out.append(Off(where, "event_timestamp", a.mean / 3600, b.mean / 3600, z))
    for column in LABELS:
        shares = label_shares(rows, column)
        for name, usual_share in profile.shares[column].items():
            share = shares.get(name, 0.0)
            z = abs(share - usual_share) / math.sqrt(usual_share * (1 - usual_share) / len(rows))
            out.append(Off(Where(column, "==", name), "share of rows", share, usual_share, z))
    if again := repeats(rows):
        out.append(Off(None, "event_id", again / len(rows), 0.0, float(again)))
    return out
