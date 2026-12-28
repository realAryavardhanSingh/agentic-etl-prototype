import json
from pathlib import Path

import pytest

from agentic_etl.bench import VISIBLE, recorded_bundle, recorded_score
from agentic_etl.engine import Scenario, run
from agentic_etl.params import Params
from agentic_etl.recordings import (
    FOLDER,
    RUNS,
    RecordedProposer,
    read_answer,
    save_answer,
    sha256,
    to_text,
)

ANSWERS = sorted((FOLDER / "answers").glob("*.json"))


def text(path):
    return path.read_text(encoding="utf-8")


@pytest.mark.parametrize("fault", VISIBLE)
def test_the_committed_bundles_can_be_made_again(fault):
    assert text(FOLDER / "bundles" / f"{fault}.json") == to_text(recorded_bundle(fault))


def test_every_visible_fault_has_three_answers():
    assert {p.stem for p in ANSWERS} == {f"{f}-{r}" for f in VISIBLE for r in range(1, RUNS + 1)}


@pytest.mark.parametrize("path", ANSWERS, ids=lambda p: p.stem)
def test_no_answer_was_edited(path):
    answer = json.loads(text(path))
    bundle = text(FOLDER / "bundles" / f"{path.stem.rsplit('-', 1)[0]}.json")
    assert answer["bundle_sha256"] == sha256(bundle)
    assert answer["prompt_sha256"] == sha256(text(FOLDER / "prompt.md"))
    assert answer["plans"] == read_answer(answer["raw_text"], json.loads(bundle))
    assert answer["recorded_by"] == "a language model"


@pytest.mark.parametrize("fault", VISIBLE)
def test_a_recorded_answer_drives_a_run(fault):
    trace = run(Scenario(fault, "harm_budget", "recorded", 0.0, "recorded"), Params())
    assert {e.label for e in trace.ledger.entries if e.label} == {"Recorded AI answer"}
    assert trace.totals.wrong_in_trial <= 100
    assert trace.steps[-1].state in ("healthy", "escalated")


def test_there_is_no_answer_for_other_evidence():
    with pytest.raises(ValueError, match="no recorded answer"):
        run(Scenario("cents", "harm_budget", "recorded", 0.0, "another"), Params())


@pytest.mark.parametrize(
    "raw",
    ["Sorry, I can't help.", "{}", "[]", '{"proposals": 3}', '{"proposals": [{"plan": "drop"}]}'],
)
def test_an_unusable_answer_ends_with_a_person(raw, tmp_path):
    for folder in ("bundles", "answers"):
        (tmp_path / folder).mkdir()
    (tmp_path / "prompt.md").write_text("x")
    (tmp_path / "bundles" / "cents.json").write_text(to_text(recorded_bundle("cents")))
    save_answer(tmp_path, "cents", 1, raw, "2026-01-01")
    assert RecordedProposer(Path(tmp_path)).propose(recorded_bundle("cents")) == []
    scenario = Scenario("cents", "harm_budget", "recorded", 0.0, "recorded")
    trace = run(scenario, Params(), recordings=tmp_path)
    assert trace.steps[-1].state == "escalated"
    assert any("no valid proposal" in e.text for e in trace.ledger.entries)
    assert sum(s.released for s in trace.steps[5:]) == 0


def test_a_fenced_answer_is_read_and_bad_plans_are_dropped():
    good = {"plan": [{"action": "Dedup", "key": "event_id"}], "reason": "r"}
    bad = {"plan": [{"action": "DropTable"}], "reason": "r"}
    raw = "```json\n" + json.dumps({"proposals": [bad, good]}) + "\n```"
    assert read_answer(raw, recorded_bundle("cents")) == [good]


def test_the_committed_score_is_current():
    path = FOLDER.parent / "results" / "recorded_agent.json"
    assert json.loads(text(path)) == json.loads(json.dumps(recorded_score()))
