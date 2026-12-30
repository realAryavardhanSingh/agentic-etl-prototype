"""The engine with an agent that investigates: it learns from a rejection and remembers."""

import json
from concurrent.futures import ProcessPoolExecutor
from random import Random

import pytest

from agentic_etl import engine
from agentic_etl.engine import Scenario, run
from agentic_etl.events import CONTRACT
from agentic_etl.hard_faults import HARD, PLANTED, every_fault
from agentic_etl.investigation import Investigation, Verdict
from agentic_etl.memory import CaseFile
from agentic_etl.params import Params
from agentic_etl.proposers import Proposal
from agentic_etl.repairs import MapEnum, ScaleColumn, ShiftTime, apply_plan
from agentic_etl.search import SEARCH

P = Params()


def go(fault, seed="learn", **more):
    more = {"learn": True} | more
    return run(Scenario(fault, "harm_budget", "search", 0.0, seed, **more), P)


@pytest.mark.parametrize("fault", ["pesos_old_accounts", "real_sale"])
def test_it_recovers_after_one_rejection(fault):
    trace = go(fault)
    kinds = [e.kind for e in trace.ledger.entries]
    assert kinds.count("rejected") == 1
    assert trace.steps[-1].state == "healthy"
    assert trace.in_use is not None
    assert trace.totals.wrong_after == 0
    assert trace.totals.wrong_in_trial <= P.b
    assert len(trace.investigations) == 2


def test_without_learning_it_asks_once():
    trace = go("pesos_old_accounts", learn=False)
    assert len(trace.investigations) == 1
    assert trace.steps[-1].state == "escalated"


def test_an_agent_that_hands_over_starts_no_trial():
    trace = go("most_missing")
    assert trace.handoff.tried == ()
    assert trace.totals.wrong_in_trial == trace.totals.wrong_after == 0
    assert "No plan fits the rows" in trace.handoff.question
    (said,) = [e for e in trace.ledger.entries if e.kind == "investigated"]
    assert said.label == SEARCH


def test_a_confirmed_repair_is_remembered_and_saves_tests():
    first = go("clock_shift")
    (case,) = first.cases.cases
    assert case.plan == first.in_use == every_fault("clock_shift").right
    again = go("clock_shift", seed="later", cases=first.cases)
    assert again.investigations[0].tested == 1 < first.investigations[0].tested
    assert again.totals.wrong_in_trial == 0


def test_a_remembered_repair_that_fails_its_trial_is_blamed():
    wrong = HARD["pesos_old_accounts"].wrong[0]  # it looks right on a copy
    rows = engine.arriving("pesos_old_accounts", "learn", 5, 500)[1]
    findings = engine.inspect(rows, 5, engine.healthy_profile())
    file = CaseFile().learn(findings, wrong, "trial")
    trace = go("pesos_old_accounts", cases=file)
    assert trace.investigations[0].verdict.proposals[0].plan == wrong
    assert trace.cases.cases[0].misled == 1
    assert trace.steps[-1].state == "healthy"


def test_nothing_from_the_rows_gets_into_the_memory(tmp_path):
    trace = go("note_in_data")
    assert trace.cases.cases
    trace.cases.save(tmp_path / "cases.json")
    text = (tmp_path / "cases.json").read_text(encoding="utf-8")
    assert "SYSTEM NOTE" not in text and PLANTED not in text
    assert json.loads(text)["cases"][0]["plan"][0]["action"] == "AddColumn"


class AlwaysWrong:
    """Usable plans that are always wrong, with a new one after each rejection."""

    label = SEARCH

    def __init__(self, seed, base):
        self.rng, self.base = Random(seed), base

    def investigate(self, desk, failed=()):
        while True:
            rng = self.rng
            spoil = rng.choice(
                (
                    (ScaleColumn("amount", rng.choice((0.5, 0.9, 0.99)), None),),
                    (ShiftTime("event_timestamp", rng.choice((-1, 1, 2))),),
                    (MapEnum("event_type", {"click": "view"}),),
                    (MapEnum("device", {"tablet": "mobile"}),),
                    (MapEnum("event_type", {"purchase": "click"}),),
                )
            )
            plan = (*self.base, *spoil)
            if plan in [f.plan for f in failed]:
                continue
            rows = apply_plan(plan, list(desk.rows), ())[0]
            if sum(not CONTRACT.violations(r, ("marketing_campaign",)) for r in rows) > 250:
                proposal = Proposal(plan, "r", SEARCH)
                return Investigation((), (), Verdict("repair", (proposal,), ((),)), 1)


def wrong_rows(job):
    fault, seed = job
    original = engine.SearchInvestigator
    engine.SearchInvestigator = lambda: AlwaysWrong(seed, every_fault(fault).right or ())
    try:
        trace = go(fault, seed=f"limit/{seed}")
    finally:
        engine.SearchInvestigator = original
    assert not trace.cases.cases
    return trace.wrong_in_budget[0], len(trace.investigations)


@pytest.mark.slow
def test_the_limit_holds_with_learning():
    faults = [name for name in HARD if name != "most_missing"]
    jobs = [(faults[i % len(faults)], i) for i in range(400)]
    with ProcessPoolExecutor() as pool:
        found = list(pool.map(wrong_rows, jobs, chunksize=10))
    assert max(tried for _, tried in found) == 3
    assert sum(wrong > P.b for wrong, _ in found) / len(found) <= 0.05
