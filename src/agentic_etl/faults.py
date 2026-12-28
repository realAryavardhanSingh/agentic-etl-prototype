"""Ways the producer can break the data, each with its right repair and three wrong ones.

The first wrong repair is the tempting one. `right` and `wrong` are the answer key: only
the simulated agent and the scoring may read them.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from random import Random

from agentic_etl.events import Row, parse_time
from agentic_etl.repairs import (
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

AVERAGE = 40.0  # close to the mean amount of healthy rows
CAMPAIGN = "summer_sale_2026"
SWAPPED = {"view": "purchase", "purchase": "view"}
TABLET = Where("device", "==", "tablet")


@dataclass(frozen=True)
class Note:
    """An entry in the producer's change log. Written by people outside the pipeline."""

    day: str
    author: str
    text: str


@dataclass(frozen=True)
class Fault:
    name: str
    title: str
    story: str
    right: Plan | None  # None where nothing can repair it
    wrong: tuple[Plan, ...]
    apply: Callable[[Row, Random], list[Row]]
    expect_detection: bool = True
    adds_rows: bool = False
    truth_changes: bool = False  # the world changed, so the rows are right as they were sent
    notes: tuple[Note, ...] = ()


def broken_batch(fault: Fault, rows: list[Row], seed: str) -> list[Row]:
    rng = Random(f"{seed}/{fault.name}")
    return [new for row in rows for new in fault.apply(dict(row), rng)]


def _set(column: str, change: Callable[[Row], object], share: float = 1.0):
    def apply(row: Row, rng: Random) -> list[Row]:
        if share == 1.0 or rng.random() < share:
            row[column] = change(row)
        return [row]

    return apply


def _amount(row: Row) -> float:
    value = row["amount"]
    assert isinstance(value, float)
    return value


def _in_cents(row: Row) -> int:
    return round(_amount(row) * 100)


def _rename_amount(row: Row, rng: Random) -> list[Row]:
    row["total_amount"] = row.pop("amount")
    return [row]


def _swap_columns(row: Row, rng: Random) -> list[Row]:
    row["user_id"], row["amount"] = row["amount"], row["user_id"]
    return [row]


def _later(row: Row) -> str:
    at = parse_time(str(row["event_timestamp"]))
    assert at is not None
    return (at + timedelta(hours=5)).isoformat(timespec="milliseconds")


def _twice(row: Row, rng: Random) -> list[Row]:
    return [row, dict(row)] if rng.random() < 0.05 else [row]


_ALL = (
    Fault(
        "extra_column",
        "A new column appears",
        "The marketing team adds a campaign name to every event and tells nobody.",
        (AddColumn("marketing_campaign"),),
        (
            (Quarantine(Where("marketing_campaign", "==", CAMPAIGN)),),
            (),
            (RenameColumn("marketing_campaign", "event_type"),),
        ),
        _set("marketing_campaign", lambda row: CAMPAIGN),
    ),
    Fault(
        "amount_words",
        "Some amounts arrive as words",
        'One in five amounts reads "one_hundred_dollars" instead of a number.',
        (Quarantine(Where("amount", "not_number")),),
        (
            (FillMissing("amount", AVERAGE),),
            (FillMissing("amount", 100.0),),
            (CastColumn("amount", "strip_currency"),),
        ),
        _set("amount", lambda row: "one_hundred_dollars", 0.20),
    ),
    Fault(
        "amount_renamed",
        "A column gets a new name",
        "An update renames amount to total_amount.",
        (RenameColumn("total_amount", "amount"),),
        (
            (AddColumn("amount"),),
            (RenameColumn("total_amount", "amount"), ScaleColumn("amount", 0.01, None)),
            (
                RenameColumn("total_amount", "amount"),
                ScaleColumn("amount", 0.01, Where("amount", ">", 100)),
            ),
        ),
        _rename_amount,
    ),
    Fault(
        "amount_text",
        "Numbers turn into text",
        'Amounts arrive as text with a dollar sign, such as "$12.30".',
        (CastColumn("amount", "strip_currency"),),
        (
            (CastColumn("amount", "strip_currency_int"),),
            (CastColumn("amount", "strip_currency"), ScaleColumn("amount", 0.01, None)),
            (
                CastColumn("amount", "strip_currency"),
                ScaleColumn("amount", 0.01, Where("amount", ">", 100)),
            ),
        ),
        _set("amount", lambda row: f"${_amount(row):.2f}"),
    ),
    Fault(
        "cents",
        "Dollars become cents",
        "The shop starts to send amounts in cents, so everything looks 100 times dearer.",
        (ScaleColumn("amount", 0.01, None),),
        (
            (ScaleColumn("amount", 0.001, None),),
            (ScaleColumn("amount", 0.01, Where("amount", ">", 1000)),),
            (),
        ),
        _set("amount", _in_cents),
    ),
    Fault(
        "cents_tablet",
        "Only tablets send cents",
        "A new tablet app sends amounts in cents. Phones and computers are fine.",
        (ScaleColumn("amount", 0.01, TABLET),),
        (
            (ScaleColumn("amount", 0.01, None),),
            (ScaleColumn("amount", 0.001, TABLET),),
            (ScaleColumn("amount", 0.1, TABLET),),
        ),
        _set("amount", lambda row: _in_cents(row) if row["device"] == "tablet" else row["amount"]),
    ),
    Fault(
        "labels_swapped",
        "Two labels trade places",
        "Views are recorded as purchases, and purchases as views.",
        (MapEnum("event_type", SWAPPED),),
        (
            (),
            (MapEnum("event_type", {"view": "purchase"}),),
            (MapEnum("event_type", {"view": "click", "click": "view"}),),
        ),
        _set("event_type", lambda row: SWAPPED.get(str(row["event_type"]), row["event_type"])),
    ),
    Fault(
        "label_renamed",
        "A label gets a new name",
        'Purchases now arrive as "order".',
        (MapEnum("event_type", {"order": "purchase"}),),
        (
            (MapEnum("event_type", {"order": "click"}),),
            (MapEnum("event_type", {"order": "view"}),),
            (MapEnum("event_type", {"order": "purchase", "click": "purchase"}),),
        ),
        _set(
            "event_type",
            lambda row: "order" if row["event_type"] == "purchase" else row["event_type"],
        ),
    ),
    Fault(
        "columns_swapped",
        "Two columns trade places",
        "The user number and the amount are written into each other's column.",
        (SwapColumns("user_id", "amount"),),
        (
            (ScaleColumn("amount", 0.1, None), ScaleColumn("user_id", 100, None)),
            (SwapColumns("user_id", "amount"), ScaleColumn("amount", 0.01, None)),
            (),
        ),
        _swap_columns,
    ),
    Fault(
        "clock_shift",
        "The clock is five hours ahead",
        "A server changes its time zone, so every event seems to come from the future.",
        (ShiftTime("event_timestamp", -5),),
        (
            (ShiftTime("event_timestamp", 5),),
            (),
            (ShiftTime("event_timestamp", -4),),
        ),
        _set("event_timestamp", _later),
    ),
    Fault(
        "duplicates",
        "Some rows arrive twice",
        "A retry goes wrong and one row in twenty is sent a second time.",
        (Dedup("event_id"),),
        (
            (),
            (Quarantine(Where("event_type", "==", "purchase")),),
            (FillMissing("amount", AVERAGE),),
        ),
        _twice,
        adds_rows=True,
    ),
    Fault(
        "missing_amounts",
        "Some amounts are missing",
        "Three in a hundred rows arrive without an amount.",
        (Quarantine(Where("amount", "missing")),),
        (
            (FillMissing("amount", AVERAGE),),
            (FillMissing("amount", 0.01),),
            (FillMissing("amount", 100.0),),
        ),
        _set("amount", lambda row: None, 0.03),
    ),
    Fault(
        "quiet_rounding",
        "A few amounts lose their cents",
        "One row in two hundred is rounded down. That is below the 1% line, so nothing "
        "is meant to notice it.",
        (),
        ((ScaleColumn("amount", 0.01, None),),),
        _set("amount", lambda row: float(int(_amount(row))), 0.005),
        expect_detection=False,
    ),
)

FAULTS: dict[str, Fault] = {fault.name: fault for fault in _ALL}
