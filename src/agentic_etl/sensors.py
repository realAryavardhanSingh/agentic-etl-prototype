"""What the pipeline can notice by itself: broken contracts and drifting numbers.

Contract findings need at least 1% of a batch to break the same rule, the same line as
the acceptable share of wrong rows. Healthy rows break none.

Drift compares each batch with a profile of healthy batches, in standard errors. The
limit of 5 was picked on healthy runs only, just above the largest deviation seen in
4,000 healthy batches (results/detection.json has the number). No fault was used.
"""

import math
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from functools import lru_cache
from typing import Any

from agentic_etl.events import (
    CONTRACT,
    Row,
    arrival,
    is_missing,
    is_number,
    parse_time,
    true_batch,
)

PROFILE_BATCHES = 40
CONTRACT_SHARE = 0.01
DRIFT_LIMIT = 5.0
LABELS = ("event_type", "device")


@dataclass(frozen=True)
class Finding:
    sensor: str  # "contract" or "drift"
    column: str
    message: str
    share: float


def lags(rows: Sequence[Row], k: int) -> list[float]:
    """Seconds between the event and its arrival in batch k."""
    times = [parse_time(t) for r in rows if isinstance(t := r.get("event_timestamp"), str)]
    return [(arrival(k) - t).total_seconds() for t in times if t is not None]


def log_amounts(rows: Sequence[Row]) -> list[float]:
    amounts = [r.get("amount") for r in rows]
    return [math.log(a) for a in amounts if is_number(a) and a > 0]  # ty: ignore[invalid-argument-type, unsupported-operator]


def _mean(values: Sequence[float]) -> float:
    return math.fsum(values) / len(values)


def _spread(values: Sequence[float]) -> float:
    centre = _mean(values)
    return math.sqrt(math.fsum((v - centre) ** 2 for v in values) / len(values))


@dataclass(frozen=True)
class Profile:
    """What healthy batches look like."""

    shares: dict[str, dict[str, float]]
    log_amount: tuple[float, float]  # mean and spread
    lag: tuple[float, float]
    summary: dict[str, Any]

    @classmethod
    def learn(cls, batches: Sequence[Sequence[Row]]) -> "Profile":
        """Batch i of the list is the one that arrived as batch i."""
        rows = [r for batch in batches for r in batch]
        amounts = log_amounts(rows)
        delays = [x for k, batch in enumerate(batches) for x in lags(batch, k)]
        return cls(
            {c: label_shares(rows, c) for c in LABELS},
            (_mean(amounts), _spread(amounts)),
            (_mean(delays), _spread(delays)),
            summarise(rows, delays),
        )


def label_shares(rows: Sequence[Row], column: str) -> dict[str, float]:
    counts = Counter(str(r.get(column)) for r in rows)
    return {name: count / len(rows) for name, count in counts.most_common(6)}


def summarise(rows: Sequence[Row], delays: Sequence[float]) -> dict[str, Any]:
    """The numbers a proposer may see about a set of rows."""

    def typical(values: Sequence[object]) -> float | None:
        numbers = sorted(v for v in values if is_number(v))  # ty: ignore[invalid-argument-type]
        return round(numbers[len(numbers) // 2], 2) if numbers else None

    columns = {}
    for name in dict.fromkeys(c for r in rows for c in r):
        values = [r.get(name) for r in rows]
        columns[name] = {
            "filled": round(sum(not is_missing(v) for v in values) / len(rows), 3),
            "numbers": round(sum(is_number(v) for v in values) / len(rows), 3),
            "median": typical(values),
        }
    devices = sorted({str(r.get("device")) for r in rows})[:6]
    return {
        "columns": columns,
        "shares": {c: {k: round(v, 3) for k, v in label_shares(rows, c).items()} for c in LABELS},
        "median_amount_by_device": {
            d: typical([r.get("amount") for r in rows if str(r.get("device")) == d])
            for d in devices
        },
        "repeated_event_ids": round(repeats(rows) / len(rows), 3),
        "mean_seconds_from_event_to_arrival": round(_mean(delays), 1) if delays else None,
    }


def repeats(rows: Sequence[Row]) -> int:
    return len(rows) - len({str(r.get("event_id")) for r in rows})


def _percent(share: float) -> str:
    return f"{100 * share:.0f}%"


def contract_findings(rows: Sequence[Row]) -> list[Finding]:
    broken = Counter(v for r in rows for v in CONTRACT.violations(r))
    findings = []
    for rule, count in broken.most_common():
        column, problem = rule.split(": ", 1)
        share = count / len(rows)
        text = f"{column} is {problem} in {_percent(share)} of rows"
        findings.append(Finding("contract", column, text, share))
    if again := repeats(rows):
        share = again / len(rows)
        text = f"{_percent(share)} of rows repeat an event_id that was already there"
        findings.append(Finding("contract", "event_id", text, share))
    return [f for f in findings if f.share >= CONTRACT_SHARE]


def deviations(rows: Sequence[Row], k: int, profile: Profile) -> list[tuple[float, Finding]]:
    """How far each number is from healthy, in standard errors."""
    n = len(rows)
    out = []
    for column in LABELS:
        now = Counter(str(r.get(column)) for r in rows)
        for name, usual in profile.shares[column].items():
            share = now[name] / n
            z = abs(share - usual) / math.sqrt(usual * (1 - usual) / n)
            text = f"{name} is {_percent(share)} of {column}, usually {_percent(usual)}"
            out.append((z, Finding("drift", column, text, share)))
    if amounts := log_amounts(rows):
        mean, spread = profile.log_amount
        now_mean = _mean(amounts)
        z = abs(now_mean - mean) / (spread / math.sqrt(len(amounts)))
        text = f"a typical amount is {math.exp(now_mean):.2f}, usually {math.exp(mean):.2f}"
        out.append((z, Finding("drift", "amount", text, len(amounts) / n)))
    if delays := lags(rows, k):
        mean, spread = profile.lag
        now_mean = _mean(delays)
        z = abs(now_mean - mean) / (spread / math.sqrt(len(delays)))
        text = (
            f"events arrive {now_mean:.0f} seconds after they happen, usually {mean:.0f}"
            if now_mean >= 0
            else f"events arrive {-now_mean / 3600:.1f} hours before they happen"
        )
        out.append((z, Finding("drift", "event_timestamp", text, len(delays) / n)))
    return out


def inspect(rows: Sequence[Row], k: int, profile: Profile) -> list[Finding]:
    drift = [finding for z, finding in deviations(rows, k, profile) if z > DRIFT_LIMIT]
    return contract_findings(rows) + drift


@lru_cache(1)
def healthy_profile(n: int = 500) -> Profile:
    return Profile.learn([true_batch("profile", k, n) for k in range(PROFILE_BATCHES)])
