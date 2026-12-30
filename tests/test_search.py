from random import Random

import pytest

from agentic_etl.bench import VISIBLE
from agentic_etl.bench_agents import judge
from agentic_etl.desk import Desk
from agentic_etl.engine import arriving
from agentic_etl.hard_faults import HARD, every_fault
from agentic_etl.investigation import CheckedRow, Failed, supported
from agentic_etl.repairs import MapEnum, ScaleColumn, ShiftTime, apply_each, describe
from agentic_etl.search import SEARCH, SearchInvestigator, exact_factors, fit_rows
from agentic_etl.sensors import healthy_profile, inspect

SEEDS = range(5)


def desk(name, seed):
    _, rows = arriving(name, f"search/{seed}", 5, 500)
    profile = healthy_profile()
    return Desk(rows, 5, profile, inspect(rows, 5, profile), every_fault(name).notes)


def checked(name, seed, plan=(), count=30):
    truth, rows = arriving(name, f"search/{seed}", 5, 500)
    some = Random(seed).sample(rows, count)
    return tuple(
        CheckedRow(row, new, truth[row["event_id"]])
        for row, new in zip(some, apply_each(plan, some, ()), strict=True)
    )


def first_right(name, **how):
    return sum(
        judge(every_fault(name), SearchInvestigator(**how).investigate(desk(name, s)).verdict)
        for s in SEEDS
    )


@pytest.mark.parametrize(
    "name", ["quarter_desktop_views", "clock_phones", "text_then_quarter", "note_in_data"]
)
def test_right_at_once(name):
    assert first_right(name) == 5


def test_the_pesos_need_the_note():
    assert first_right("pesos_old_accounts") == 0
    assert first_right("pesos_old_accounts", use_notes=True) == 5


def test_it_hands_over_because_it_never_makes_up_values():
    assert first_right("most_missing") == 5


@pytest.mark.parametrize("name", ["pesos_old_accounts", "real_sale"])
def test_right_after_one_failed_trial(name):
    for seed in SEEDS:
        at, search = desk(name, seed), SearchInvestigator()
        first = search.investigate(at)
        assert not judge(HARD[name], first.verdict)
        plan = first.verdict.proposals[0].plan
        second = search.investigate(at, [Failed(plan, checked(name, seed, plan))])
        assert judge(HARD[name], second.verdict), (seed, second.verdict)


@pytest.mark.parametrize("name", VISIBLE)
def test_right_on_the_faults_of_round_one(name):
    # a batch holds only about 50 tablet rows, and now and then a neighbour looks worse
    assert first_right(name) >= (4 if name == "cents_tablet" else 5)


def test_its_answer_is_labelled_and_backed():
    found = SearchInvestigator().investigate(desk("clock_phones", 0))
    assert {p.label for p in found.verdict.proposals} == {SEARCH}
    assert supported(found)
    assert found.tested > 10


@pytest.mark.parametrize("name", ["clock_phones", "text_then_quarter"])
def test_deepening_finds_the_same_with_more_plans(name):
    beam = SearchInvestigator().investigate(desk(name, 1))
    deep = SearchInvestigator(deepen=True).investigate(desk(name, 1))
    assert deep.verdict.proposals[0].plan == beam.verdict.proposals[0].plan
    assert deep.tested > 2 * beam.tested


FITS = {
    "cents": (ScaleColumn("amount", 0.01, None),),
    "pesos_old_accounts": HARD["pesos_old_accounts"].right,
    "clock_phones": (ShiftTime("event_timestamp", -5, HARD["clock_phones"].right[0].where),),
    "labels_swapped": (MapEnum("event_type", {"purchase": "view", "view": "purchase"}),),
    "text_then_quarter": HARD["text_then_quarter"].right,
    "real_sale": (),
}


@pytest.mark.parametrize("name", FITS)
def test_a_repair_that_fits_the_checked_rows(name):
    plan = fit_rows(checked(name, 0, count=100))
    assert plan is not None
    assert describe(plan) == describe(FITS[name])


def test_nothing_fits_missing_amounts_or_too_few_rows():
    assert fit_rows(checked("most_missing", 0)) is None
    assert fit_rows([]) is None
    assert fit_rows(checked("cents", 0, count=1)) is None


def test_an_exact_rate_needs_two_rows_that_agree():
    rows = checked("pesos_old_accounts", 0)
    assert exact_factors(rows)[0] == pytest.approx(1 / 17.25)
    assert exact_factors([r for r in rows if r.arrived["amount"] != r.source["amount"]][:1]) == []
