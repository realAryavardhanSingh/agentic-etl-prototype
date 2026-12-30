from collections import Counter

import pytest

from agentic_etl.events import CONTRACT, same_row, true_batch


def test_a_seed_fixes_the_batch():
    assert true_batch("a", 3, 50) == true_batch("a", 3, 50)
    assert true_batch("a", 3, 50) != true_batch("b", 3, 50)
    assert true_batch("a", 3, 50) != true_batch("a", 4, 50)


def test_true_rows_meet_the_contract_and_have_the_stated_shares():
    rows = [r for k in range(40) for r in true_batch("shares", k, 500)]
    assert [v for r in rows for v in CONTRACT.violations(r)] == []
    assert len({r["event_id"] for r in rows}) == len(rows)
    types = Counter(r["event_type"] for r in rows)
    devices = Counter(r["device"] for r in rows)
    for name, share in {"view": 0.70, "click": 0.25, "purchase": 0.05}.items():
        assert types[name] / len(rows) == pytest.approx(share, abs=0.01)
    for name, share in {"mobile": 0.60, "desktop": 0.30, "tablet": 0.10}.items():
        assert devices[name] / len(rows) == pytest.approx(share, abs=0.012)


@pytest.mark.parametrize(
    ("change", "word"),
    [
        ({"amount": 0}, "range"),
        ({"amount": 1000.01}, "range"),
        ({"amount": "12.30"}, "number"),
        ({"amount": None}, "missing"),
        ({"amount": float("nan")}, "number"),
        ({"amount": True}, "number"),
        ({"user_id": 999}, "range"),
        ({"user_id": 1234.5}, "whole number"),
        ({"event_type": "order"}, "allowed"),
        ({"device": "fridge"}, "allowed"),
        ({"device": ["mobile"]}, "allowed"),
        ({"event_timestamp": "yesterday"}, "time"),
        ({"event_id": ""}, "missing"),
        ({"marketing_campaign": "x"}, "unexpected"),
    ],
)
def test_the_contract_names_what_is_wrong(change, word):
    row = true_batch("c", 0, 1)[0] | change
    (message,) = CONTRACT.violations(row)
    assert word in message


def test_a_column_can_be_allowed():
    row = true_batch("c", 0, 1)[0] | {"marketing_campaign": "x"}
    assert CONTRACT.violations(row, allowed={"marketing_campaign"}) == []


def test_same_row_compares_contract_columns_only():
    row = true_batch("c", 0, 1)[0]
    assert same_row(row | {"marketing_campaign": "x"}, row)
    assert not same_row(row | {"amount": 1.0}, row)
