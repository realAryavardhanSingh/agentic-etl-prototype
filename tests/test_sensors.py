import pytest

from agentic_etl.bench import detection
from agentic_etl.engine import healthy_profile
from agentic_etl.events import true_batch
from agentic_etl.faults import FAULTS, broken_batch
from agentic_etl.params import Params
from agentic_etl.sensors import DRIFT_LIMIT, inspect
from agentic_etl.watch import AuditWatch


@pytest.fixture(scope="module")
def measured():
    return detection()


def test_every_visible_fault_is_found_within_two_batches(measured):
    for name, fault in FAULTS.items():
        if fault.expect_detection:
            assert measured["faults"][name]["found_at_all"] == 20, name


def test_healthy_data_rarely_raises_an_alarm(measured):
    assert measured["healthy_batches"] == 4000
    assert measured["false_alarms"] <= 4
    assert measured["largest_healthy_deviation"] < DRIFT_LIMIT + 1


def test_quiet_rounding_is_missed(measured):
    assert measured["faults"]["quiet_rounding"]["batches_looked_at"] == 60
    assert measured["faults"]["quiet_rounding"]["found_at_all"] <= 2


def test_findings_are_plain_sentences():
    rows = broken_batch(FAULTS["cents"], true_batch("x", 0, 500), "x")
    first = inspect(rows, 0, healthy_profile())[0]
    assert first.sensor == "contract"
    assert first.message.startswith("amount is outside the range 0 to 1000 in 9")


def test_the_audit_watch_fires_on_bad_rows_only():
    watch = AuditWatch(Params())
    assert not any(watch.add(30, 0) for _ in range(1000))
    assert watch.add(30, 30)
    slow = AuditWatch(Params())
    assert next(i for i in range(100) if slow.add(30, 3)) < 15
