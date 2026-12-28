import json
from pathlib import Path

import pytest

from agentic_etl.bench import VISIBLE
from agentic_etl.cli import trace_requests
from agentic_etl.engine import Scenario, run
from agentic_etl.params import Params
from agentic_etl.policies import POLICIES
from agentic_etl.replay import gain_limit
from agentic_etl.web_api import handle

RUN = {"op": "run", "fault": "cents", "error": 1, "policies": ["harm_budget"], "seed": "w"}


def ask(request):
    return json.loads(handle(json.dumps(request)))


def test_a_run_gives_the_numbers_of_the_engine():
    lane = ask(RUN)["lanes"][0]
    trace = run(Scenario("cents", "harm_budget", "dial", 1.0, "w"), Params())
    assert lane["steps"]["released"] == [s.released for s in trace.steps]
    assert lane["steps"]["wrong"] == [s.wrong for s in trace.steps]
    assert lane["totals"]["held"] == trace.totals.held
    assert [e["text"] for e in lane["entries"]] == [e.text for e in trace.ledger.entries]
    assert lane["log_intact"] is True


def test_recorded_answers_use_the_recorded_evidence():
    answer = ask({"op": "run", "fault": "cents", "proposer": "recorded", "policies": ["copy_test"]})
    labels = {e["label"] for e in answer["lanes"][0]["entries"]}
    assert labels == {None, "Recorded AI answer"}


def test_a_ring_comes_with_its_limit():
    answer = ask({"op": "ring", "gain": 0.2, "d": 3})
    assert answer["limit"] == gain_limit(3)
    assert len(answer["values"]) == 61


@pytest.mark.parametrize(
    "bad",
    [
        "not json",
        "[]",
        "null",
        "{}",
        '{"op": "drop"}',
        json.dumps(RUN | {"fault": "x"}),
        json.dumps(RUN | {"fault": ["x"]}),
        json.dumps(RUN | {"error": 2}),
        json.dumps(RUN | {"error": "often"}),
        json.dumps(RUN | {"error": True}),
        json.dumps(RUN | {"policies": []}),
        json.dumps(RUN | {"policies": "harm_budget"}),
        json.dumps(RUN | {"policies": ["harm_budget"] * 7}),
        json.dumps(RUN | {"policies": [["x"]]}),
        json.dumps(RUN | {"seed": 3}),
        json.dumps(RUN | {"seed": "x" * 100}),
        json.dumps(RUN | {"revert_at": "soon"}),
        json.dumps(RUN | {"revert_at": 3}),
        json.dumps(RUN | {"proposer": "live"}),
        '{"op": "ring", "gain": 0.2}',
        '{"op": "ring", "gain": "x", "d": 3}',
        '{"op": "ring", "gain": NaN, "d": 3}',
        '{"op": "ring", "gain": 0.2, "d": 1000000}',
        '{"op": "ring", "gain": 0.2, "d": 1.5}',
        "[" * 100_000,
    ],
)
def test_an_unusable_request_gets_an_error_not_a_crash(bad):
    answer = json.loads(handle(bad))
    assert list(answer) == ["error"]
    assert isinstance(answer["error"], str)


def test_a_good_answer_has_no_error_field():
    answer = ask(RUN)
    assert "error" not in answer
    assert answer["error_rate"] == 1


@pytest.mark.parametrize("fault", VISIBLE)
def test_the_recorded_runs_of_the_website_are_up_to_date(fault):
    folder = Path(__file__).parent.parent / "site" / "traces"
    for name, request in trace_requests(fault).items():
        lanes = json.loads((folder / f"{name}.json").read_text(encoding="utf-8"))["lanes"]
        assert [lane["policy"] for lane in lanes] == list(POLICIES)
        again = ask(request | {"policies": ["harm_budget"]})["lanes"][0]
        assert lanes[list(POLICIES).index("harm_budget")] == again
