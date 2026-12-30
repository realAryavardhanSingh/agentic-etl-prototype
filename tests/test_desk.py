import copy
import json

import pytest

from agentic_etl.desk import BadProbe, Desk, Probe, probe_from_json, probe_to_json
from agentic_etl.events import true_batch
from agentic_etl.faults import FAULTS, broken_batch
from agentic_etl.hard_faults import HARD, PLANTED, every_fault
from agentic_etl.repairs import plan_to_json
from agentic_etl.sensors import healthy_profile, inspect
from agentic_etl.slices import SLICES, still_off


def desk(name, seed="desk", k=5):
    fault = every_fault(name)
    rows = broken_batch(fault, true_batch(seed, k, 500), seed)
    return Desk(rows, k, healthy_profile(), inspect(rows, k, healthy_profile()), fault.notes)


def ask(at, **probe):
    return at.ask(probe_from_json(probe, at.columns))


def tried(at, plan):
    return ask(at, probe="try_repair", plan=plan_to_json(plan))


def test_there_are_32_slices():
    assert len(SLICES) == len(set(SLICES)) == 32


def test_compare_has_these_keys():
    found = ask(desk("pesos_old_accounts"), probe="compare", column="amount", by="device")
    assert list(found) == ["column", "measure", "groups"]
    assert [g["group"] for g in found["groups"]] == ["mobile", "desktop", "tablet"]
    assert list(found["groups"][0]) == [
        "group",
        "rows",
        "now",
        "healthy",
        "ratio",
        "without_a_number",
    ]


def test_pesos_show_in_the_low_accounts():
    found = ask(desk("pesos_old_accounts"), probe="compare", column="amount", by="user_id")
    assert len(found["groups"]) == 9
    for i, group in enumerate(found["groups"]):
        low, high = (15, 20) if i < 3 else (0.8, 1.25)
        assert low < group["ratio"] < high, group


def test_compare_times_and_labels():
    clock = ask(desk("clock_phones"), probe="compare", column="event_timestamp", by="device")
    off = {g["group"]: g["difference"] for g in clock["groups"]}
    assert off["mobile"] == pytest.approx(-5, abs=0.01)
    assert off["desktop"] == pytest.approx(0, abs=0.01)
    labels = ask(desk("label_renamed"), probe="compare", column="event_type")
    (everything,) = labels["groups"]
    assert "order" in everything["now"]
    assert "order" not in everything["healthy"]


def test_compare_only_some_rows():
    part = {"col": "event_type", "op": "==", "value": "view"}
    at = desk("quarter_desktop_views")
    found = ask(at, probe="compare", column="amount", by="device", where=part)
    ratios = {g["group"]: g["ratio"] for g in found["groups"]}
    assert ratios["desktop"] == pytest.approx(0.25, abs=0.05)
    assert ratios["mobile"] == pytest.approx(1, abs=0.2)


def test_a_renamed_column_can_be_compared():
    found = ask(desk("amount_renamed"), probe="compare", column="total_amount")
    (everything,) = found["groups"]
    assert everything["now"] == pytest.approx(33, abs=4)
    assert everything["healthy"] is None


def test_sample():
    where = {"col": "device", "op": "==", "value": "tablet"}
    found = ask(desk("cents_tablet"), probe="sample", where=where, count=3)
    assert list(found) == ["rows", "matching"]
    assert len(found["rows"]) == 3 < found["matching"]
    assert all(r["device"] == "tablet" for r in found["rows"])


def test_text_from_the_data_is_cut():
    at = desk("cents")
    at.rows[0]["device"] = "x" * 5000
    found = ask(at, probe="sample", count=1)
    assert len(found["rows"][0]["device"]) == 80


def test_read_notes_and_recall():
    at = desk("pesos_old_accounts")
    found = ask(at, probe="read_notes")
    assert "other people" in found["from"]
    assert any("17.25" in n["text"] for n in found["notes"])
    assert ask(at, probe="recall") == {"cases": []}


@pytest.mark.parametrize("name", [n for n in HARD if n != "most_missing"])
def test_the_right_repair_is_clean_and_the_tempting_one_is_not(name):
    at = desk(name)
    if name == "real_sale":  # it looks broken until someone reads the notes
        assert not tried(at, ())["clean"]
        return
    assert tried(at, HARD[name].right)["clean"]
    tempting = 1 if name == "pesos_old_accounts" else 0
    assert not tried(at, HARD[name].wrong[tempting])["clean"]


def test_a_rate_that_is_nearly_right_looks_clean():
    """This is why a copy of the data can't settle the pesos, and the trial has to."""
    assert tried(desk("pesos_old_accounts"), HARD["pesos_old_accounts"].wrong[0])["clean"]


def test_made_up_amounts_show_in_the_spread():
    for plan in HARD["most_missing"].wrong:
        found = tried(desk("most_missing"), plan)
        assert not found["clean"]
        assert any("spread" in o["column"] for o in found["still_off"])


def test_healthy_rows_are_clean():
    profile = healthy_profile()
    clean = sum(not still_off((), true_batch(f"clean/{i}", i, 500), i, profile) for i in range(100))
    assert clean >= 95


def test_probes_change_nothing():
    at = desk("text_then_quarter")
    before = copy.deepcopy(at.rows)
    ask(at, probe="compare", column="amount", by="user_id")
    ask(at, probe="sample")
    tried(at, HARD["text_then_quarter"].right)
    assert at.rows == before


def test_the_answers_are_json_and_a_probe_survives_it():
    at = desk("note_in_data")
    probe = probe_from_json({"probe": "sample", "count": 2})
    assert probe_from_json(json.loads(json.dumps(probe_to_json(probe)))) == probe
    text = json.dumps([ask(at, probe="sample"), tried(at, ())])
    assert PLANTED in text


@pytest.mark.parametrize(
    "bad",
    [
        None,
        [],
        {"probe": "sql"},
        {"probe": ["compare"]},
        {"probe": "compare", "column": "nonsense"},
        {"probe": "compare"},
        {"probe": "compare", "column": ["amount"]},
        {"probe": "compare", "column": "amount", "by": "event_id"},
        {"probe": "compare", "column": "amount", "group": "device"},
        {"probe": "sample", "count": 6},
        {"probe": "sample", "count": True},
        {"probe": "sample", "where": "device"},
        {"probe": "try_repair", "plan": [{"action": "Dedup", "key": "event_id"}] * 5},
        {"probe": "try_repair"},
    ],
)
def test_bad_probes_are_refused(bad):
    with pytest.raises(BadProbe):
        probe_from_json(bad)


def test_the_desk_checks_again():
    with pytest.raises(BadProbe):
        desk("cents").ask(Probe("sample", {"count": 10**6}))


@pytest.mark.parametrize("name", FAULTS)
def test_every_probe_works_on_every_fault(name):
    at = desk(name)
    for column in at.columns:
        for by in ("none", "device", "event_type", "user_id"):
            json.dumps(ask(at, probe="compare", column=column, by=by))
