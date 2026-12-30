import pytest

from agentic_etl.events import true_batch
from agentic_etl.faults import FAULTS, broken_batch

NAMES = [
    "extra_column",
    "amount_words",
    "amount_renamed",
    "amount_text",
    "cents",
    "cents_tablet",
    "labels_swapped",
    "label_renamed",
    "columns_swapped",
    "clock_shift",
    "duplicates",
    "missing_amounts",
    "quiet_rounding",
]


def test_the_registry_holds_exactly_the_thirteen_faults():
    assert list(FAULTS) == NAMES
    assert all(name == fault.name for name, fault in FAULTS.items())
    assert [n for n, f in FAULTS.items() if not f.expect_detection] == ["quiet_rounding"]


@pytest.mark.parametrize("name", NAMES)
def test_each_fault_changes_rows_without_touching_the_input(name):
    rows = true_batch("f", 0, 500)
    before = [dict(r) for r in rows]
    broken = broken_batch(FAULTS[name], rows, "s")
    assert broken != before
    assert rows == before
    assert broken == broken_batch(FAULTS[name], rows, "s")


def test_cents_tablet_changes_only_tablets():
    rows = true_batch("f", 0, 2000)
    broken = broken_batch(FAULTS["cents_tablet"], rows, "s")
    changed = {a["device"] for a, b in zip(rows, broken, strict=True) if a != b}
    assert changed == {"tablet"}


@pytest.mark.parametrize(
    ("name", "share", "room"),
    [
        ("quiet_rounding", 0.005, 0.002),
        ("amount_words", 0.20, 0.01),
        ("missing_amounts", 0.03, 0.005),
    ],
)
def test_partial_faults_hit_the_stated_share(name, share, room):
    rows = true_batch("f", 0, 20_000)
    broken = broken_batch(FAULTS[name], rows, "s")
    changed = sum(a != b for a, b in zip(rows, broken, strict=True)) / len(rows)
    assert changed == pytest.approx(share, abs=room)


def test_duplicates_repeat_five_percent_of_rows():
    rows = true_batch("f", 0, 20_000)
    assert len(broken_batch(FAULTS["duplicates"], rows, "s")) / 20_000 == pytest.approx(
        1.05, abs=0.005
    )
