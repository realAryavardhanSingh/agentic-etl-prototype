"""Command line: run one incident, or make the files in results/ again."""

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from agentic_etl import bench, bench_agents, scorecard
from agentic_etl.engine import Scenario, run
from agentic_etl.faults import FAULTS
from agentic_etl.hard_faults import HARD, every_fault
from agentic_etl.params import Params
from agentic_etl.policies import POLICIES
from agentic_etl.recordings import FOLDER, RUNS, SEED, save_answer, save_step, sha256, to_text
from agentic_etl.report import fill_front_page, front_page_parts, results_readme
from agentic_etl.report_agents import (
    agent_parts,
    evaluation_parts,
    scorecard_section,
    scorecard_sentence,
)
from agentic_etl.web_api import handle

ROOT = Path.cwd()
ON_THE_PAGE = (*bench.VISIBLE, *HARD)  # faults of the website


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=1) + "\n", encoding="utf-8")
    print(f"wrote {path}")


def run_command(args: argparse.Namespace) -> None:
    seed = args.seed or (SEED if args.agent == "recorded" else "demo")
    scenario = Scenario(
        args.fault,
        args.policy,
        args.agent,
        args.error,
        seed,
        revert_at=args.revert_at,
        learn=args.policy == "harm_budget",
    )
    trace = run(scenario, Params())
    fault = every_fault(args.fault)
    print(f"{fault.title}. {fault.story}\n")
    for entry in trace.ledger.entries:
        label = f"  [{entry.label}]" if entry.label else ""
        print(f"batch {entry.data['k']:>2}  {entry.text}{label}")
    t = trace.totals
    wrong = t.wrong_in_trial + t.wrong_after
    print(
        f"\nEnd: {trace.steps[-1].state}. Wrong rows let through: {wrong}. "
        f"Rows held on arrival: {t.held:,} of {trace.rows_in:,}. "
        f"Log intact: {trace.ledger.verify()}."
    )
    if trace.handoff:
        print(f"\n# For the person on call\n\n{trace.handoff.to_markdown()}")


def bench_command(args: argparse.Namespace) -> None:
    out = args.out
    if args.agents:
        bench_agents_command(out)
        return
    write_json(out / "repair_truth.json", bench.repair_truth())
    write_json(out / "detection.json", bench.detection())
    write_json(out / "rules.json", bench.rules_score())
    rows = bench.row_benchmark(args.row_seeds)
    write_json(out / "rows.json", rows)
    data = bench.benchmark(args.incidents, rows)
    write_json(out / "benchmark.json", data)
    write_results_readme(out)
    if out == ROOT / "results":
        recorded = json.loads((out / "recorded_agent.json").read_text(encoding="utf-8"))
        fill(ROOT / "README.md", front_page_parts(data, recorded))


def write_results_readme(out: Path) -> None:
    data = json.loads((out / "benchmark.json").read_text(encoding="utf-8"))
    text, scores = results_readme(data, data["mixed"][0]["incidents"]), out / "scorecard.json"
    if scores.exists():
        text += scorecard_section(json.loads(scores.read_text(encoding="utf-8")))
    (out / "README.md").write_text(text, encoding="utf-8")
    print(f"wrote {out / 'README.md'}")


def scorecard_command(args: argparse.Namespace) -> None:
    if not args.all:
        found = scorecard.window(args.policy, args.error, args.seed, Params())
        print(scorecard.describe(args.policy, args.error, found))
        return
    data = scorecard.scorecard()
    write_json(ROOT / "results" / "scorecard.json", data)
    write_results_readme(ROOT / "results")
    fill(ROOT / "README.md", {"scorecard": f"\n{scorecard_sentence(data)}\n"})


def bench_agents_command(out: Path) -> None:
    data = bench_agents.evaluation()
    write_json(out / "agents.json", data)
    if out == ROOT / "results":
        fill(ROOT / "docs" / "evaluation.md", evaluation_parts(data))
        fill(ROOT / "README.md", agent_parts(data))


def fill(page: Path, parts: dict[str, str]) -> None:
    page.write_text(fill_front_page(page.read_text(encoding="utf-8"), parts), encoding="utf-8")
    print(f"updated {page}")


def trace_command(args: argparse.Namespace) -> None:
    """The recorded runs of the website, which play while the live engine loads."""
    args.out.mkdir(parents=True, exist_ok=True)
    for fault in ON_THE_PAGE:
        for name, request in trace_requests(fault).items():
            path = args.out / f"{name}.json"
            path.write_text(handle(json.dumps(request)) + "\n", encoding="utf-8")
    print(f"wrote {2 * len(ON_THE_PAGE)} runs to {args.out}")


def trace_requests(fault: str) -> dict[str, dict[str, Any]]:
    same = {"op": "run", "fault": fault, "policies": list(POLICIES), "seed": "demo"}
    return {
        f"{fault}-dial": same | {"proposer": "dial", "error": 1},
        f"{fault}-recorded": same | {"proposer": "recorded"},
    }


def record_command(args: argparse.Namespace) -> None:
    if args.next:
        next_questions(args.asked, args.runs)
        return
    if args.take:
        take_answer(args.asked, args.take, args.answer, args.date)
        return
    if args.bundles:
        for fault in bench.VISIBLE:
            path = FOLDER / "bundles" / f"{fault}.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(to_text(bench.recorded_bundle(fault)), encoding="utf-8")
            print(f"wrote {path}")
    if args.answer:
        raw = args.answer.read_text(encoding="utf-8")
        save_answer(FOLDER, args.fault, args.run, raw, args.date)
    if args.score:
        write_json(ROOT / "results" / "recorded_agent.json", bench.recorded_score())


def next_questions(folder: Path, runs: int) -> None:
    """Writes every open question to a file whose name says nothing about the fault."""
    folder.mkdir(parents=True, exist_ok=True)
    prompt = (FOLDER / "investigate.md").read_text(encoding="utf-8")
    wanted = [item for item in bench_agents.recordings() if item.run <= runs]
    found = bench.in_parallel(bench_agents.open_step, wanted)
    index = {}
    for item, step in zip(wanted, found, strict=True):
        if step is None:
            continue
        number, question = step
        name = sha256(f"{item.kind}/{item.key}/{number}")[:10]
        index[name] = {"kind": item.kind, "key": item.key, "step": number}
        (folder / f"{name}.md").write_text(f"{prompt}\n{question}", encoding="utf-8")
        (folder / f"{name}.question").write_text(question, encoding="utf-8")
    write_json(folder / ".index.json", index)
    print(f"{len(index)} open questions: {' '.join(index)}")


def take_answer(folder: Path, name: str, answer: Path, day: str) -> None:
    item = json.loads((folder / ".index.json").read_text(encoding="utf-8")).get(name)
    if item is None:
        raise ValueError(f"there is no open question {name!r}")
    prompt = (FOLDER / "investigate.md").read_text(encoding="utf-8")
    question = (folder / f"{name}.question").read_text(encoding="utf-8")
    raw = answer.read_text(encoding="utf-8")
    where = FOLDER / item["kind"]
    print(f"wrote {save_step(where, prompt, item['key'], item['step'], question, raw, day)}")


def parser() -> argparse.ArgumentParser:
    top = argparse.ArgumentParser(prog="etl", description=__doc__)
    commands = top.add_subparsers(required=True, metavar="command")

    one = commands.add_parser("run", help="break the pipeline once and watch it")
    one.add_argument("--fault", choices=(*FAULTS, *HARD), default="cents")
    one.add_argument("--policy", choices=POLICIES, default="harm_budget")
    one.add_argument("--agent", choices=("dial", "rules", "recorded", "search"), default="dial")
    one.add_argument("--error", type=float, default=0.5, help="how often the dial agent is wrong")
    one.add_argument("--seed")
    one.add_argument("--revert-at", type=int, help="batch where the producer goes back to normal")
    one.set_defaults(do=run_command)

    many = commands.add_parser("bench", help="make the files in results/ again")
    many.add_argument("--incidents", type=int, default=5000)
    many.add_argument("--row-seeds", type=int, default=5)
    many.add_argument("--out", type=Path, default=ROOT / "results")
    many.add_argument("--agents", action="store_true", help="only results/agents.json")
    many.set_defaults(do=bench_command)

    window = commands.add_parser("scorecard", help="service levels over many incidents")
    window.add_argument("--policy", choices=POLICIES, default="harm_budget")
    window.add_argument("--error", type=float, default=0.5, help="how often the agent is wrong")
    window.add_argument("--seed", default="window/0")
    window.add_argument("--all", action="store_true", help="make results/scorecard.json again")
    window.set_defaults(do=scorecard_command)

    trace = commands.add_parser("trace", help="make the recorded runs of the website again")
    trace.add_argument("--out", type=Path, default=ROOT / "site" / "traces")
    trace.set_defaults(do=trace_command)

    record = commands.add_parser("record", help="write evidence bundles, store raw answers")
    record.add_argument("--bundles", action="store_true", help="write recordings/bundles")
    record.add_argument("--answer", type=Path, help="file with one raw answer")
    record.add_argument("--fault", choices=bench.VISIBLE)
    record.add_argument("--run", type=int, choices=range(1, RUNS + 1))
    record.add_argument("--date", help="day of the recording, YYYY-MM-DD")
    record.add_argument("--next", action="store_true", help="write the questions still open")
    record.add_argument("--runs", type=int, default=bench_agents.RUNS, help="only runs up to this")
    record.add_argument("--take", metavar="KEY", help="store --answer for this open question")
    record.add_argument("--asked", type=Path, default=FOLDER / "_ask", help="folder of questions")
    record.add_argument("--score", action="store_true", help="write results/recorded_agent.json")
    record.set_defaults(do=record_command)
    return top


def main(argv: Sequence[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        args.do(args)
    except ValueError as problem:
        print(f"etl: {problem}", file=sys.stderr)
        return 2
    return 0
