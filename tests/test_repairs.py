import json
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from agentic_etl import repairs as r
from agentic_etl.events import CONTRACT, same_row, true_batch
from agentic_etl.faults import FAULTS, broken_batch

DETECTED = [n for n, f in FAULTS.items() if f.expect_detection]


@pytest.mark.parametrize("name", DETECTED)
def test_the_right_repair_restores_every_row_it_keeps(name):
    fault = FAULTS[name]
    rows = true_batch("right", 0, 2000)
    truth = {row["event_id"]: row for row in rows}
    broken = broken_batch(fault, rows, "s")
    repaired, quarantined = r.apply_plan(fault.right, broken, set())
    assert len(repaired) + len(quarantined) == len(broken)
    assert len(repaired) >= 0.75 * len(broken)
    assert len({row["event_id"] for row in repaired}) == len(repaired)
    allowed = r.allowed_columns(fault.right)
    for row in repaired:
        assert same_row(row, truth[row["event_id"]])
        assert CONTRACT.violations(row, allowed) == []


@pytest.mark.parametrize("name", DETECTED)
def test_every_listed_wrong_repair_is_useless_or_more_than_one_percent_wrong(name):
    fault = FAULTS[name]
    assert len(fault.wrong) == 3
    for plan in fault.wrong:
        usable, wrong = r.measure(plan, fault, "truth", rows=5_000)
        assert usable < 0.5 or wrong > 0.01


def test_stated_wrong_shares():
    every_amount = (r.ScaleColumn("amount", 0.001, None),)
    assert every_amount in FAULTS["cents"].wrong
    assert r.measure(every_amount, FAULTS["cents"], "t", 5_000)[1] == 1.0
    every_row = (r.ScaleColumn("amount", 0.01, None),)
    assert every_row in FAULTS["cents_tablet"].wrong
    assert 0.85 <= r.measure(every_row, FAULTS["cents_tablet"], "t", 5_000)[1] <= 0.95


def test_a_repeat_from_an_earlier_batch_is_caught():
    rows = true_batch("d", 0, 10)
    seen = {rows[0]["event_id"]}
    repaired, quarantined = r.apply_plan((r.Dedup("event_id"),), rows, seen)
    assert quarantined == [rows[0]]
    assert len(repaired) == 9
    assert seen == {rows[0]["event_id"]}


@pytest.mark.parametrize(
    ("fault", "plan"),
    [
        ("amount_renamed", FAULTS["amount_renamed"].right),
        ("amount_text", FAULTS["amount_text"].right),
        ("columns_swapped", FAULTS["columns_swapped"].right),
    ],
)
def test_preconditions_hold_back_rows_when_the_producer_goes_back_to_normal(fault, plan):
    repaired, _ = r.apply_plan(plan, true_batch("back", 0, 500), set())
    assert repaired == []


@pytest.mark.parametrize(
    "bad",
    [
        "not a list",
        [{"action": "DropTable"}],
        [{"col": "amount"}],
        ["ScaleColumn"],
        [{"action": "AddColumn", "col": "nonsense"}],
        [{"action": "ScaleColumn", "col": "amount", "factor": 0.01}],
        [{"action": "AddColumn", "col": "amount", "why": "x"}],
        [{"action": "Dedup", "key": "event_id"}] * 5,
        [{"action": "ScaleColumn", "col": "amount", "factor": 0, "where": None}],
        [{"action": "ScaleColumn", "col": "amount", "factor": True, "where": None}],
        [{"action": "ScaleColumn", "col": "amount", "factor": float("inf"), "where": None}],
        [{"action": "CastColumn", "col": "amount", "how": "eval"}],
        [{"action": "MapEnum", "col": "device", "mapping": {}}],
        [{"action": "MapEnum", "col": "device", "mapping": {"a": 1}}],
        [{"action": "Quarantine", "where": None}],
        [{"action": "Quarantine", "where": {"col": "amount", "op": "<=", "value": 1}}],
        [{"action": "Quarantine", "where": {"col": "amount", "op": ">", "value": "x"}}],
        [{"action": "Quarantine", "where": {"col": "amount", "op": "missing"}}],
        [{"action": "FillMissing", "col": "amount", "value": None}],
    ],
)
def test_bad_plans_are_refused(bad):
    with pytest.raises(r.BadPlan):
        r.plan_from_json(bad)


def test_the_known_columns_can_be_given():
    plan = [{"action": "RenameColumn", "old": "price", "new": "amount"}]
    with pytest.raises(r.BadPlan):
        r.plan_from_json(plan)
    assert r.plan_from_json(plan, {"price", "amount"}) == (r.RenameColumn("price", "amount"),)


def test_descriptions_are_plain_words():
    assert r.describe(()) == "leave the data as it is"
    assert r.describe(FAULTS["cents_tablet"].right) == (
        "multiply amount by 0.01 where device is tablet"
    )


cols = st.sampled_from(sorted(r.KNOWN_COLUMNS))
number = st.integers(-(10**6), 10**6) | st.floats(allow_nan=False, allow_infinity=False)
where = st.one_of(
    st.builds(r.Where, cols, st.just("=="), st.text(max_size=8) | number),
    st.builds(r.Where, cols, st.sampled_from([">", "<"]), number),
    st.builds(r.Where, cols, st.sampled_from(["missing", "not_number"]), st.none()),
)
conditions = where | st.builds(r.Both, where, where)
actions = st.one_of(
    st.builds(r.RenameColumn, cols, cols),
    st.builds(r.CastColumn, cols, st.sampled_from(["strip_currency", "strip_currency_int"])),
    st.builds(r.ScaleColumn, cols, number.filter(bool), st.none() | conditions),
    st.builds(r.AddColumn, cols),
    st.builds(
        r.MapEnum, cols, st.dictionaries(st.text(max_size=8), st.text(max_size=8), min_size=1)
    ),
    st.builds(r.SwapColumns, cols, cols),
    st.builds(r.ShiftTime, cols, st.floats(-1e4, 1e4), st.none() | conditions),
    st.builds(r.FillMissing, cols, number | st.text(max_size=8)),
    st.builds(r.Dedup, cols),
    st.builds(r.Quarantine, conditions),
)
plans = st.lists(actions, max_size=4).map(tuple)
odd = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(),
    st.floats(),
    st.text(max_size=12),
    st.lists(st.integers(), max_size=2),
    st.sampled_from(["$12.30", "9999-12-31T23:59:59", "view", "0001-01-01", "$١٢", "1e999"]),
)
rows_ = st.lists(st.dictionaries(cols | st.text(max_size=4), odd, max_size=8), max_size=6)


@given(plans)
def test_plans_survive_json(plan):
    assert r.plan_from_json(json.loads(json.dumps(r.plan_to_json(plan)))) == plan


@given(plans, rows_)
def test_applying_a_plan_never_raises_or_loses_a_row(plan, rows):
    before = repr(rows)
    repaired, quarantined = r.apply_plan(plan, rows, set())
    assert len(repaired) + len(quarantined) == len(rows)
    assert all(any(q is row for row in rows) for q in quarantined)
    assert repr(rows) == before
    for row in repaired:
        CONTRACT.violations(row)
    assert isinstance(r.describe(plan), str)


def test_below_and_both_conditions():
    old_views = r.Both(r.Where("user_id", "<", 4000), r.Where("event_type", "==", "view"))
    assert old_views.holds({"user_id": 3999, "event_type": "view"})
    assert not old_views.holds({"user_id": 4000, "event_type": "view"})
    assert not old_views.holds({"user_id": 3999, "event_type": "click"})
    assert str(old_views) == "user_id is below 4000 and event_type is view"
    plan = (r.ShiftTime("event_timestamp", -5, old_views),)
    assert r.describe(plan).endswith(
        "by -5 hours where user_id is below 4000 and event_type is view"
    )
    assert r.plan_from_json(json.loads(json.dumps(r.plan_to_json(plan)))) == plan


def test_old_recorded_plans_round_trip_unchanged():
    answers = sorted(Path(__file__).parents[1].glob("recordings/answers/*.json"))
    assert answers
    for path in answers:
        for item in json.loads(path.read_text(encoding="utf-8"))["plans"]:
            assert r.plan_to_json(r.plan_from_json(item["plan"])) == item["plan"]


def test_three_conditions_are_refused():
    one = {"col": "device", "op": "==", "value": "tablet"}
    for parts in ([one] * 3, [one], [], [one, {"all": [one, one]}], [one, None], "device"):
        with pytest.raises(r.BadPlan):
            r.plan_from_json([{"action": "Quarantine", "where": {"all": parts}}])


def touched(action):
    contract = r.contract_of(action)
    return contract.changes | contract.adds | contract.removes


BATCHES = {name: broken_batch(f, true_batch("c", 0, 12), "c") for name, f in FAULTS.items()}


@given(plans, st.sampled_from(sorted(BATCHES)))
def test_event_id_is_never_changed(plan, name):
    if any("event_id" in touched(a) for a in plan):
        return
    for before, after in zip(BATCHES[name], r.apply_each(plan, BATCHES[name], ()), strict=True):
        assert after is None or after["event_id"] == before["event_id"]


@given(actions, st.sampled_from(sorted(BATCHES)))
def test_an_action_changes_only_what_its_contract_names(action, name):
    contract = r.contract_of(action)
    assert contract.needs
    for before, after in zip(
        BATCHES[name], r.apply_each((action,), BATCHES[name], ()), strict=True
    ):
        if after is None:
            continue
        assert r.keeps_contract(action, before, after)
        shared = before.keys() & after.keys()
        assert {c for c in shared if before[c] != after[c]} <= contract.changes
        assert after.keys() - before.keys() <= contract.adds
        assert before.keys() - after.keys() <= contract.removes


def test_a_row_that_breaks_the_contract_is_held(monkeypatch):
    honest = r.ScaleColumn.apply

    def greedy(self, row):
        if row["device"] == "tablet":
            row["user_id"] = 1000
        return honest(self, row)

    monkeypatch.setattr(r.ScaleColumn, "apply", greedy)
    rows = true_batch("greedy", 0, 200)
    out = r.apply_each((r.ScaleColumn("amount", 1.0, None),), rows, ())
    for before, after in zip(rows, out, strict=True):
        assert (after is None) == (before["device"] == "tablet")
