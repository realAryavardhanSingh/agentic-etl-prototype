"""The README and the docs say only what the files behind them say."""

import json
import re
from pathlib import Path

import pytest

from agentic_etl.report import fill_front_page, front_page_parts

ROOT = Path(__file__).parent.parent
PAGES = [ROOT / "README.md", ROOT / "docs" / "how-it-works.md", ROOT / "results" / "README.md"]
README = PAGES[0].read_text(encoding="utf-8")


def read(path):
    return json.loads((ROOT / path).read_text(encoding="utf-8"))


def anchors(text):
    titles = re.findall(r"^#+ (.+)$", text, re.M)
    return {re.sub(r"[^\w\- ]", "", t.lower()).replace(" ", "-") for t in titles}


def test_the_numbers_in_the_readme_are_the_committed_results():
    parts = front_page_parts(read("results/benchmark.json"), read("results/recorded_agent.json"))
    assert fill_front_page(README, parts) == README, "run `uv run etl bench`"


def test_the_results_table_matches_the_benchmark():
    cells = {r["policy"]: r for r in read("results/benchmark.json")["mixed"] if r["error"] == 0.5}
    table = README.split("| How repairs are handled")[1].split("\n\n")[0].splitlines()[2:]
    shown = {line.split("|")[1].strip(" *"): line.split("|")[2:5] for line in table}
    assert len(shown) == len(cells) == 6
    ours, strict = shown["Harm budget"], shown["One strict test on a copy"]
    assert float(ours[0]) == round(cells["harm_budget"]["mean_wrong"], 1)
    assert int(ours[1]) == cells["harm_budget"]["max_wrong"]
    assert float(strict[0]) == round(cells["strict_test"]["mean_wrong"], 1)


def test_a_losing_result_is_in_the_first_five_rows():
    table = README.split("| How repairs are handled")[1].split("\n\n")[0].splitlines()[2:7]
    average = [float(line.split("|")[2]) for line in table]
    assert min(average[1:]) < average[0]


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
