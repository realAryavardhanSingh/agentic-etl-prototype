"""The recorded investigations: real answers, one file for each step."""

import json

import pytest

from agentic_etl.bench_agents import Recording, open_step, recordings
from agentic_etl.engine import Scenario, run
from agentic_etl.hard_faults import HARD, every_fault
from agentic_etl.params import Params
from agentic_etl.proposers import RECORDED
from agentic_etl.recordings import FOLDER, SEED, save_step, sha256

FIELDS = {"transcript_sha256", "prompt_sha256", "recorded_on", "recorded_by", "run", "raw_text"}
FILES = sorted(
    path for kind in ("investigations", "one_look") for path in (FOLDER / kind).glob("*/*.json")
)
STARTED = [item for item in recordings() if (FOLDER / item.kind / item.key).exists()]


def steps(item):
    return len(list((FOLDER / item.kind / item.key).glob("*.json")))


def test_there_are_answers_and_not_too_many():
    assert 28 <= len(FILES) <= 160


@pytest.mark.parametrize("path", FILES, ids=lambda p: f"{p.parent.name}/{p.stem}")
def test_an_answer_says_where_it_comes_from(path):
    answer = json.loads(path.read_text(encoding="utf-8"))
    assert set(answer) == FIELDS
    assert answer["recorded_by"] == "a language model"
    prompt = (FOLDER / "investigate.md").read_text(encoding="utf-8")
    assert answer["prompt_sha256"] == sha256(prompt)


@pytest.mark.parametrize("item", STARTED, ids=lambda i: f"{i.kind}/{i.key}")
def test_the_engine_asks_what_was_answered(item):
    """Every stored answer is used, because the engine still asks the same questions."""
    left = open_step(item)
    assert left is None or left[0] == steps(item) + 1


def test_the_question_names_no_fault():
    prompt = (FOLDER / "investigate.md").read_text(encoding="utf-8")
    for item in [Recording("investigations", name) for name in HARD]:
        _, question = open_step(item, FOLDER / "bundles")
        for name in HARD:
            assert name not in prompt + question
        assert every_fault(item.fault).story not in prompt + question


def test_a_question_without_an_answer_hands_over(tmp_path):
    scenario = Scenario("clock_phones", "harm_budget", "recorded", 0.0, SEED)
    trace = run(scenario, Params(), recordings=tmp_path)
    assert trace.steps[-1].state == "escalated"
    assert "no recorded answer" in trace.handoff.question
    assert trace.totals.wrong_in_trial == 0


@pytest.mark.parametrize("kind", ["investigations", "one_look"])
def test_a_useless_answer_is_kept_and_hands_over(kind, tmp_path):
    item = Recording(kind, "clock_phones")
    step, question = open_step(item, tmp_path)
    path = save_step(tmp_path / kind, "p", item.key, step, question, "I would say cents.", "d")
    assert json.loads(path.read_text(encoding="utf-8"))["raw_text"] == "I would say cents."
    trace = run(item.scenario, Params(), recordings=tmp_path)
    assert trace.steps[-1].state == "escalated"
    assert trace.investigations[0].broken
    assert {e.label for e in trace.ledger.entries if e.kind == "investigated"} == {RECORDED}


def test_a_stored_answer_is_never_replaced(tmp_path):
    save_step(tmp_path, "p", "cents-1", 1, "q", "{}", "d")
    with pytest.raises(ValueError, match="already recorded"):
        save_step(tmp_path, "p", "cents-1", 1, "q", "[]", "d")
