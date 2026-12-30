import pytest

from agentic_etl.engine import Scenario, run
from agentic_etl.events import CONTRACT, true_batch
from agentic_etl.faults import FAULTS, broken_batch
from agentic_etl.hard_faults import HARD, HELD_OUT, every_fault, held_out, known_fault
from agentic_etl.params import Params
from agentic_etl.repairs import Quarantine, Where, describe, measure
from agentic_etl.sensors import healthy_profile, inspect

REPAIRABLE = [n for n, f in HARD.items() if f.right]


def test_the_seven_faults():
    assert list(HARD) == [
        "pesos_old_accounts",
        "quarter_desktop_views",
        "clock_phones",
        "text_then_quarter",
        "real_sale",
        "most_missing",
        "note_in_data",
    ]
    assert len(REPAIRABLE) == 5
    assert all(3 <= len(f.notes) <= 4 for f in HARD.values())


def test_round_one_fault_list_is_unchanged():
    assert len(FAULTS) == 13
    assert not FAULTS.keys() & HARD.keys()
    assert all(not f.notes and not f.truth_changes for f in FAULTS.values())


@pytest.mark.parametrize("name", HARD)
def test_every_hard_fault_is_detected_in_20_seeds(name):
    for i in range(20):
        rows = broken_batch(HARD[name], true_batch(f"hard/{i}", 0, 500), f"hard/{i}")
        assert inspect(rows, 0, healthy_profile()), i


@pytest.mark.parametrize("name", REPAIRABLE)
def test_right_repairs_are_right(name):
    usable, wrong = measure(HARD[name].right, HARD[name], "right", 5000)
    assert usable >= 0.95
    assert wrong <= 0.01


def test_nothing_repairs_most_missing():
    fault = HARD["most_missing"]
    assert fault.right is None
    for plan in (*fault.wrong, (Quarantine(Where("amount", "missing")),), ()):
        usable, wrong = measure(plan, fault, "missing", 5000)
        assert usable < 0.5 or wrong > 0.01, describe(plan)


def test_a_real_sale_is_wrong_to_repair():
    sale = HARD["real_sale"]
    assert measure((), sale, "sale", 5000) == (1.0, 0.0)
    for plan in sale.wrong:
        usable, wrong = measure(plan, sale, "sale", 5000)
        assert wrong > 0.01 or usable < 0.95, describe(plan)


@pytest.mark.parametrize("name", REPAIRABLE)
def test_tempting_repairs_are_wrong(name):
    for plan in HARD[name].wrong:
        usable, wrong = measure(plan, HARD[name], "tempting", 5000)
        assert usable < 0.5 or wrong > 0.01, describe(plan)


def test_held_out_is_deterministic_and_visible():
    first = [held_out(i) for i in range(HELD_OUT)]
    held_out.cache_clear()
    again = [held_out(i) for i in range(HELD_OUT)]
    assert [(f.story, f.right, f.wrong) for f in first] == [
        (f.story, f.right, f.wrong) for f in again
    ]
    assert 0.25 < sum(len(f.right) == 2 for f in first) / HELD_OUT < 0.55
    assert len({repr(f.right) for f in first}) > 80
    for fault in first:
        rows = broken_batch(fault, true_batch("seen", 3, 500), "seen")
        assert any(CONTRACT.violations(r) for r in rows) or inspect(rows, 3, healthy_profile())
        usable, wrong = measure(fault.right, fault, "seen", 1000)
        assert (usable, wrong) == (1.0, 0.0), (fault.story, describe(fault.right))


def test_names_lead_to_faults():
    assert every_fault("cents") is FAULTS["cents"]
    assert every_fault("real_sale") is HARD["real_sale"]
    assert every_fault("held_out_17") is held_out(17)
    for name in ("held_out_200", "held_out_-1", "held_out_01", "held_out_", "held_out_x", "x"):
        assert not known_fault(name)
    with pytest.raises(ValueError):
        held_out(200)


@pytest.mark.parametrize("name", REPAIRABLE)
def test_the_engine_runs_the_right_repair(name):
    trace = run(Scenario(name, "harm_budget", "dial", 0.0, "hard"), Params())
    assert trace.in_use == HARD[name].right
    assert trace.totals.wrong_in_trial == trace.totals.wrong_after == 0


def test_the_engine_lets_a_real_sale_through():
    trace = run(Scenario("real_sale", "harm_budget", "dial", 0.0, "hard"), Params())
    assert trace.in_use == ()
    assert trace.totals.wrong_after == trace.totals.wrong_in_trial == 0
    assert "leave the data as it is" in " ".join(e.text for e in trace.ledger.entries)


def test_the_simulated_agent_has_nothing_right_to_say_about_missing_amounts():
    trace = run(Scenario("most_missing", "harm_budget", "dial", 0.0, "hard"), Params())
    assert trace.steps[-1].state == "escalated"
    assert not any(e.kind == "proposal" for e in trace.ledger.entries)
