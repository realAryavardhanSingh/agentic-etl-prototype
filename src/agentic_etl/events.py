"""Generated click-stream events and the contract they have to meet."""

import functools
import math
from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime, timedelta
from operator import itemgetter
from random import Random

type Row = dict[str, object]

START = datetime(2026, 1, 5, 9, 0, 0)  # arrival of batch 0; one batch a minute
EVENT_TYPES = {"view": 0.70, "click": 0.25, "purchase": 0.05}
DEVICES = {"mobile": 0.60, "desktop": 0.30, "tablet": 0.10}
LOG_MEAN, LOG_SPREAD, LOWEST, HIGHEST = 3.5, 0.6, 5.0, 1000.0
COLUMNS = ("event_id", "event_timestamp", "event_type", "user_id", "amount", "device")
_EXPECTED = frozenset(COLUMNS)


def arrival(k: int) -> datetime:
    return START + timedelta(minutes=k)


def true_batch(seed: str, k: int, n: int) -> list[Row]:
    """The rows the producer meant to send in batch k."""
    rng = Random(f"{seed}/true/{k}")
    uniform = rng.random
    at = arrival(k)
    rows: list[Row] = []
    for _ in range(n):
        sent = at - timedelta(milliseconds=int(uniform() * 60_000))
        amount = math.exp(rng.gauss(LOG_MEAN, LOG_SPREAD))
        rows.append(
            {
                "event_id": f"{rng.getrandbits(64):016x}",
                "event_timestamp": sent.isoformat(timespec="milliseconds"),
                "event_type": _pick(EVENT_TYPES, uniform()),
                "user_id": 1000 + int(uniform() * 9000),
                "amount": round(min(max(amount, LOWEST), HIGHEST), 2),
                "device": _pick(DEVICES, uniform()),
            }
        )
    return rows


def _pick(shares: dict[str, float], at: float) -> str:
    for name, share in shares.items():
        at -= share
        if at < 0:
            return name
    return next(reversed(shares))


def is_number(value: object) -> bool:
    """A finite int or float. True and False don't count."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:
        return False


def is_missing(value: object) -> bool:
    return value is None or value == ""


@functools.lru_cache(4096)
def parse_time(text: str) -> datetime | None:
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return None


@dataclass(frozen=True)
class Contract:
    """What every row must look like. Whether event_id is unique needs more than one
    row, so that check sits with the sensors."""

    columns: tuple[str, ...] = COLUMNS

    def violations(self, row: Row, allowed: Collection[str] = ()) -> list[str]:
        found = []
        if len(row) > len(self.columns) or row.keys() != _EXPECTED:
            extra = [c for c in row if c not in self.columns and c not in allowed]
            found = [f"{c}: unexpected column" for c in extra]
        for column in self.columns:
            value = row.get(column)
            if value is None or value == "":
                found.append(f"{column}: missing")
            elif problem := self._problem(column, value):
                found.append(f"{column}: {problem}")
        return found

    @staticmethod
    def _problem(column: str, value: object) -> str | None:
        match column:
            case "amount":
                if isinstance(value, bool) or not isinstance(value, int | float):
                    return "not a number"
                if not is_number(value):
                    return "not a finite number"
                return None if 0 < value <= 1000 else "outside the range 0 to 1000"
            case "user_id":
                if type(value) is not int:
                    return "not a whole number"
                return None if 1000 <= value <= 9999 else "outside the range 1000 to 9999"
            case "event_type":
                known = isinstance(value, str) and value in EVENT_TYPES
                return None if known else "not an allowed value"
            case "device":
                known = isinstance(value, str) and value in DEVICES
                return None if known else "not an allowed value"
            case "event_timestamp":
                known = isinstance(value, str) and parse_time(value) is not None
                return None if known else "not a time"
            case _:
                return None if isinstance(value, str) else "not text"


CONTRACT = Contract()


_values = itemgetter(*COLUMNS)


def same_row(row: Row, truth: Row) -> bool:
    """What an audit checks: does the row say what the source system says?"""
    try:
        return _values(row) == _values(truth)
    except KeyError:
        return False
