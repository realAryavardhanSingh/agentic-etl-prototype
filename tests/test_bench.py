import json
from pathlib import Path

import pytest

from agentic_etl.bench import ERRORS, benchmark, repair_truth, row_benchmark
from agentic_etl.cli import main
from agentic_etl.policies import POLICIES
from agentic_etl.report import losing_results, results_readme

RESULTS = Path(__file__).parent.parent / "results"


@pytest.fixture(scope="module")
def small():
    return benchmark(50, row_benchmark(1, ["amount_renamed"]))


def test_the_benchmark_repeats_itself(small):
    again = benchmark(50, row_benchmark(1, ["amount_renamed"]))
    assert json.dumps(small) == json.dumps(again)


def test_every_policy_and_error_rate_appears(small):
    for part in ("mixed", "subtle", "revert"):
        cells = [(r["error"], r["policy"]) for r in small[part]]
        assert cells == [(e, p) for e in ERRORS for p in POLICIES]
    assert {r["policy"] for r in small["rows"]} == set(POLICIES)
    assert len(small["settings_grid"]) == 54


def test_run_prints_a_labelled_log(capsys):
    assert main(["run", "--fault", "cents", "--error", "1"]) == 0
    text = capsys.readouterr().out
    assert "[Simulated agent]" in text
    assert "Waiting for a person" in text
    assert "Log intact: True" in text


def test_a_bad_value_gives_a_message_not_a_crash(capsys):
    assert main(["run", "--error", "7"]) == 2
    assert "between 0 and 1" in capsys.readouterr().err


def committed(name):
    return json.loads((RESULTS / name).read_text(encoding="utf-8"))


def test_the_committed_tables_come_from_the_committed_numbers():
    data = committed("benchmark.json")
    incidents = data["mixed"][0]["incidents"]
    assert (
        (RESULTS / "README.md")
        .read_text(encoding="utf-8")
        .startswith(results_readme(data, incidents))
    )
    assert len(losing_results(data)) == 7


def test_the_committed_benchmark_supports_the_promise():
    data = committed("benchmark.json")
    assert data["mixed"][0]["incidents"] == 5000
    for row in data["adversary"] + data["settings_grid"]:
        assert row["trials_over_budget"] <= 0.05
    for row in data["mixed"] + data["subtle"]:
        if row["policy"] == "harm_budget":
            assert row["trials_over_budget"] <= 0.05


def test_the_committed_repair_truth_is_current():
    assert committed("repair_truth.json") == json.loads(json.dumps(repair_truth()))


def test_the_worst_moment_to_switch_back_is_reported():
    data = committed("benchmark.json")
    over = [r["revert_at"] for r in data["revert_times"] if r["trials_over_budget"] > 0]
    assert over == list(range(over[0], over[-1] + 1))
    assert all(r["trials_over_budget"] in (0, 1) for r in data["revert_times"])
    text = " ".join(losing_results(data))
    assert f"batches {over[0]} to {over[-1]} " in text
    assert f"{max(r['max_wrong_in_trial'] for r in data['revert_times']):,}" in text
