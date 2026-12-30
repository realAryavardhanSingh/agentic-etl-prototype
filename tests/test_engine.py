import pytest

from agentic_etl import engine
from agentic_etl.bench import in_parallel
from agentic_etl.engine import Scenario, run
from agentic_etl.faults import FAULTS
from agentic_etl.params import Params
from agentic_etl.policies import POLICIES
from agentic_etl.proposers import Proposal
from agentic_etl.repairs import BadPlan, measure, plan_from_json

P = Params()
DETECTED = [n for n, f in FAULTS.items() if f.expect_detection]


def go(fault="cents", policy="harm_budget", error=0.0, seed="t", **more):
    return run(Scenario(fault, policy, "dial", error, seed, **more), P)


def test_a_scenario_fixes_the_trace():
    assert go(error=0.5).to_json() == go(error=0.5).to_json()
    assert go(error=0.5).to_json() != go(error=0.5, seed="u").to_json()


@pytest.mark.parametrize("fault", DETECTED)
def test_a_right_agent_heals_the_pipeline_without_a_wrong_row(fault):
    trace = go(fault)
    t = trace.totals
    assert (t.wrong_in_trial, t.wrong_after, t.leaked_before_detection) == (0, 0, 0)
    assert trace.steps[-1].state == "healthy"
    assert t.batches_to_full == 24
    assert trace.ledger.verify()


def wrong_agent(fault):
    """Twenty runs with an agent that is always wrong: last state, promotions, wrong rows."""
    traces = [go(fault, error=1.0, seed=f"wrong/{seed}") for seed in range(20)]
    return [
        (
            t.steps[-1].state,
            sum(e.kind == "promoted" for e in t.ledger.entries),
            t.totals.wrong_in_trial,
            t.totals.wrong_after,
        )
        for t in traces
    ]


def test_a_wrong_agent_never_gets_a_wrong_repair_promoted():
    trials = []
    for fault, runs in zip(DETECTED, in_parallel(wrong_agent, DETECTED), strict=True):
        for state, promoted, wrong_in_trial, wrong_after in runs:
            assert (state, promoted, wrong_after) == ("escalated", 0, 0), fault
            trials.append(wrong_in_trial)
    assert len(trials) == 240
    # the promise is a share of trials, not a ceiling for each one
    assert sum(wrong > P.b for wrong in trials) / len(trials) <= 0.05


def test_audits_from_before_the_incident_say_nothing_about_a_repair():
    trace = go("clock_shift", error=1.0)
    assert all(s.released == 0 for s in trace.steps[5:])


def test_dropping_most_rows_is_refused_before_any_trial():
    trace = go("extra_column", error=1.0)
    kinds = [e.kind for e in trace.ledger.entries]
    assert kinds.count("refused") == 3
    assert "trial" not in kinds
    assert all(s.released == 0 for s in trace.steps[5:])


@pytest.mark.parametrize("policy", POLICIES)
@pytest.mark.parametrize("fault", ["cents", "duplicates", "amount_words", "labels_swapped"])
def test_every_row_ends_in_exactly_one_place(policy, fault):
    trace = go(fault, policy, error=0.6, seed="places")
    places = [trace.released, trace.quarantined, trace.recalled]
    assert sum(map(len, places)) == trace.rows_in
    assert len(set().union(*places)) == trace.rows_in
    t = trace.totals
    assert t.released == len(trace.released)
    assert t.recalled == len(trace.recalled)


def test_recalled_rows_still_count_as_wrong():
    trace = go("cents_tablet", "apply_at_once", error=1.0)
    t = trace.totals
    assert t.recalled > 0
    assert t.wrong_after > 0
    assert not trace.wrong_keys & trace.released
    assert sum(s.wrong for s in trace.steps) == t.wrong_after + t.wrong_in_trial


def test_a_producer_that_goes_back_to_normal_ends_with_a_person_and_a_plain_warning():
    trace = go(revert_at=20)
    assert trace.steps[-1].state == "escalated"
    text = " ".join(e.text for e in trace.ledger.entries)
    assert "the harm budget doesn't cover" in text
    last_release = max(s.k for s in trace.steps if s.released)
    assert last_release < 20 + P.d + 1


def test_a_change_after_promotion_sets_off_the_audit_watch():
    trace = go(revert_at=45)
    kinds = [e.kind for e in trace.ledger.entries]
    assert "alarm" in kinds
    assert trace.steps[-1].state == "escalated"
    assert trace.totals.wrong_after == pytest.approx(3 * P.n, abs=P.n)


def test_the_quiet_fault_runs_through():
    trace = go("quiet_rounding")
    assert {s.state for s in trace.steps} == {"healthy"}
    assert trace.totals.leaked_before_detection > 0


def test_a_row_known_to_be_wrong_is_never_released():
    """The loose test on a copy promotes repairs that leave 10% wrong rows."""
    checked = 0
    for seed in range(8):
        trace = go("cents_tablet", "copy_test", error=1.0, seed=f"known/{seed}")
        if trace.totals.batches_to_full is not None:
            assert not trace.known_wrong & (trace.released | trace.recalled)
            checked += bool(trace.known_wrong)
    assert checked


def test_the_rules_can_drive_a_run():
    trace = run(Scenario("cents_tablet", "harm_budget", "rules", 0, "r"), P)
    assert trace.steps[-1].state == "healthy"
    assert {e.label for e in trace.ledger.entries if e.label} == {"Rule-based, no AI"}


@pytest.mark.parametrize(
    "bad",
    [
        {"fault": "nonsense"},
        {"policy": "nonsense"},
        {"proposer": "nonsense"},
        {"error": 2.0},
        {"batches": 0},
    ],
)
def test_impossible_scenarios_are_refused(bad):
    given = {"fault": "cents", "policy": "harm_budget", "proposer": "dial", "error": 0.0}
    with pytest.raises(ValueError):
        run(Scenario(**(given | {"seed": "s"} | bad)), P)


@pytest.mark.parametrize("fault", ["cents", "amount_renamed", "duplicates"])
def test_no_valid_plan_can_crash_the_engine(fault, monkeypatch):
    columns = ["event_id", "event_timestamp", "device", "amount", "user_id"]
    plans = [[{"action": "RenameColumn", "old": a, "new": b}] for a in columns for b in columns]
    plans += [[{"action": "SwapColumns", "a": a, "b": b}] for a in columns for b in columns]
    tried = 0
    for data in plans:
        try:
            plan = plan_from_json(data)
        except BadPlan:
            continue
        tried += 1
        proposals = [Proposal(plan, "odd but valid", "Simulated agent")]
        monkeypatch.setattr(engine.DialProposer, "propose", lambda self, f, p=proposals: p)
        scenario = Scenario(fault, "apply_at_once", "dial", 1.0, "odd", batches=8)
        assert run(scenario, Params()).ledger.verify()
        measure(plan, FAULTS[fault], "odd", 50)
    assert tried > 10


def test_an_alarm_after_a_promotion_counts_against_the_memory():
    trace = go(revert_at=45)
    assert "alarm" in [e.kind for e in trace.ledger.entries]
    assert [case.misled for case in trace.cases.cases] == [1]
