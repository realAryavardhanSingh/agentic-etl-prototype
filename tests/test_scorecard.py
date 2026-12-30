import json

import pytest

from agentic_etl import scorecard as sc
from agentic_etl.count_model import Outcome
from agentic_etl.params import Params
from agentic_etl.policies import POLICIES
from agentic_etl.recordings import FOLDER
from agentic_etl.report_agents import scorecard_section, scorecard_sentence

ROOT = FOLDER.parent
COMMITTED = json.loads((ROOT / "results" / "scorecard.json").read_text(encoding="utf-8"))


def test_the_error_budget_is_a_thousandth_of_the_rows():
    w = sc.Window(300_000)
    assert w.error_budget == 300
    w.book(wrong=299, held=0, signed_off=False)
    assert not w.spent and w.right_enough
    w.book(wrong=1, held=0, signed_off=False)
    assert w.spent and w.right_enough
    w.book(wrong=1, held=0, signed_off=True)
    assert not w.right_enough and w.signed_off == 1


def test_a_postmortem_from_a_fifth_of_the_budget():
    w = sc.Window(300_000)
    w.book(60, 0, False)
    assert w.postmortems == 0
    w.book(61, 0, False)
    assert w.postmortems == 1


def test_late_rows():
    w = sc.Window(1000)
    w.book(0, 100, False)
    assert w.fresh_enough
    w.book(0, 1, False)
    assert not w.fresh_enough


def test_no_incident_means_both_levels_are_met(monkeypatch):
    monkeypatch.setattr(sc, "INCIDENTS", 0.0)
    w = sc.window("harm_budget", 1.0, "quiet", Params())
    assert (w.incidents, w.wrong, w.held) == (0, 0, 0)
    assert w.right_enough and w.fresh_enough


def test_a_person_comes_first_exactly_when_the_budget_is_spent(monkeypatch):
    wrong, errors = iter([200, 99, 1, 0]), []

    def incident(seed, error, kinds, p):
        errors.append(error)
        return [0.0]

    monkeypatch.setattr(sc, "poisson", lambda rng, mean: 4)
    monkeypatch.setattr(sc, "incident", incident)
    monkeypatch.setattr(sc, "simulate", lambda *a: Outcome(wrong_in_trial=next(wrong), held=10))
    w = sc.window("harm_budget", 0.5, "x", Params())
    assert errors == [0.5, 0.5, 0.5, sc.PERSON_WRONG]
    assert w.signed_off == 1
    assert w.held == 4 * 10 + sc.SIGN_OFF * Params().n


def test_four_incidents_on_average():
    counts = [sc.poisson(sc.Random(f"p{i}"), 4.0) for i in range(4000)]
    assert sum(counts) / len(counts) == pytest.approx(4, abs=0.1)
    assert 0 in counts


def test_the_committed_file_is_made_by_this_code():
    assert len(COMMITTED["results"]) == len(sc.ERRORS) * len(POLICIES)
    row = next(r for r in COMMITTED["results"] if (r["error"], r["policy"]) == (0.5, "harm_budget"))
    assert sc._many(("harm_budget", 0.5, COMMITTED["results"][0]["windows"])) == row


def test_the_pages_show_the_committed_file():
    page = (ROOT / "results" / "README.md").read_text(encoding="utf-8")
    assert page.endswith(scorecard_section(COMMITTED))
    assert scorecard_sentence(COMMITTED) in (ROOT / "README.md").read_text(encoding="utf-8")


def test_one_window_in_words():
    w = sc.window("harm_budget", 0.5, "window/0", Params())
    text = sc.describe("harm_budget", 0.5, w)
    assert "of 300 allowed" in text and "Fresh rows" in text
