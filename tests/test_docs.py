"""The README and the docs say only what the files behind them say."""

import json
import re
from pathlib import Path

import pytest

from agentic_etl.engine import Scenario, run
from agentic_etl.look_alikes import LATER, PAIRS, memory_of
from agentic_etl.params import Params
from agentic_etl.report import fill_front_page, front_page_parts
from agentic_etl.report_agents import agent_parts, evaluation_parts

ROOT = Path(__file__).parent.parent
PAGES = [ROOT / "README.md", *sorted((ROOT / "docs").rglob("*.md")), ROOT / "results" / "README.md"]
README = PAGES[0].read_text(encoding="utf-8")


def read(path):
    return json.loads((ROOT / path).read_text(encoding="utf-8"))


def anchors(text):
    titles = re.findall(r"^#+ (.+)$", text, re.M)
    return {re.sub(r"[^\w\- ]", "", t.lower()).replace(" ", "-") for t in titles}


def test_the_numbers_in_the_readme_are_the_committed_results():
    parts = front_page_parts(read("results/benchmark.json"), read("results/recorded_agent.json"))
    assert fill_front_page(README, parts) == README, "run `uv run etl bench`"


def test_the_numbers_about_the_agents_are_the_committed_results():
    data = read("results/agents.json")
    assert fill_front_page(README, agent_parts(data)) == README, "run `uv run etl bench --agents`"
    page = (ROOT / "docs" / "evaluation.md").read_text(encoding="utf-8")
    assert fill_front_page(page, evaluation_parts(data)) == page


def test_the_results_table_matches_the_benchmark():
    cells = {r["policy"]: r for r in read("results/benchmark.json")["mixed"] if r["error"] == 0.5}
    table = README.split("| How repairs are handled")[1].split("\n\n")[0].splitlines()[2:]
    shown = {line.split("|")[1].strip(" *"): line.split("|")[2:5] for line in table}
    assert len(shown) == len(cells) == 6
    ours, strict = shown["Harm budget"], shown["One strict test on a copy"]
    for policy, line in (("harm_budget", ours), ("strict_test", strict)):
        assert float(line[0]) == round(cells[policy]["mean_wrong"], 1)
        assert int(line[1].replace(",", "")) == cells[policy]["p95_wrong"]


def test_what_the_text_says_about_the_strict_test_is_true():
    ours, strict = (
        next(r for r in read("results/benchmark.json")["mixed"] if (r["error"], r["policy"]) == c)
        for c in ((0.5, "harm_budget"), (0.5, "strict_test"))
    )
    assert strict["p95_wrong"] < ours["p95_wrong"]
    assert strict["max_wrong"] > 3 * ours["max_wrong"]
    table = README.split("| How repairs are handled")[1].split("\n\n")[0].splitlines()[2:7]
    assert any("strict test" in line for line in table), "a losing result belongs near the top"


def test_the_picture_is_described_with_the_numbers_of_its_run():
    lanes = {
        lane["policy"]: lane["totals"] for lane in read("site/traces/cents-dial.json")["lanes"]
    }
    for policy in ("harm_budget", "copy_test"):
        wrong = lanes[policy]["wrong_in_trial"] + lanes[policy]["wrong_after"]
        assert re.search(rf"\b{wrong}\b", README.split("alt=")[1].split(">")[0])


@pytest.mark.parametrize("page", [*PAGES, ROOT / "site" / "index.html"], ids=lambda p: p.name)
def test_no_big_words(page):
    text = page.read_text(encoding="utf-8").lower()
    for word in ("first of its kind", "novel", "guaranteed", "production-ready"):
        assert word not in text


def test_every_reference_is_cited_and_every_citation_has_one():
    text, references = README.split("\n## References\n")
    cited = [int(n) for n in re.findall(r"\[(\d+)\]\(#references\)", text)]
    listed = [int(n) for n in re.findall(r"^(\d+)\. .+\]\(https://", references, re.M)]
    assert listed == list(range(1, len(listed) + 1))
    assert set(cited) == set(listed)


def test_the_case_board_is_described_with_its_own_numbers():
    lanes = read("site/traces/pesos_old_accounts-recorded.json")["lanes"]
    found = lanes[0]["investigations"][0]
    states = [s["state"] for s in found["suspects"]]
    text = README.split("alt=")[2].split(">")[0]
    assert f"After {len(found['tests'])} tests" in text
    assert (states.count("supported"), states.count("ruled_out")) == (1, 2)


@pytest.mark.parametrize("page", PAGES, ids=lambda p: str(p.relative_to(ROOT)))
def test_every_link_inside_the_repository_works(page):
    text = page.read_text(encoding="utf-8")
    links = re.findall(r"\]\(([^)\s]+)\)", text) + re.findall(
        r'(?:src|srcset|href)="([^"]+)"', text
    )
    for link in links:
        if link.startswith("http"):
            continue
        path, _, anchor = link.partition("#")
        target = (page.parent / path).resolve() if path else page
        assert target.exists(), link
        if anchor:
            assert anchor in anchors(target.read_text(encoding="utf-8")), link


def test_how_often_the_recorded_agent_asked_its_memory():
    asked = [
        any(t.probe.name == "recall" for found in trace.investigations for t in found.tests)
        for first, alike in PAIRS
        for fault in (first, alike)
        for trace in [
            run(
                Scenario(fault, "harm_budget", "recorded", 0, LATER, cases=memory_of(first)),
                Params(),
            )
        ]
    ]
    text = f"in only {sum(asked)} of its {len(asked)} runs"
    assert text in (ROOT / "docs" / "evaluation.md").read_text(encoding="utf-8")
