"""Command line: run one incident, or make the files in results/ again."""

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from agentic_etl import bench
from agentic_etl.engine import Scenario, run
from agentic_etl.faults import FAULTS
from agentic_etl.params import Params
from agentic_etl.policies import POLICIES
from agentic_etl.report import results_readme

ROOT = Path.cwd()


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=1) + "\n", encoding="utf-8")
    print(f"wrote {path}")


def run_command(args: argparse.Namespace) -> None:
    scenario = Scenario(
        args.fault, args.policy, args.agent, args.error, args.seed, revert_at=args.revert_at
    )
    trace = run(scenario, Params())
    print(f"{FAULTS[args.fault].title}. {FAULTS[args.fault].story}\n")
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


def bench_command(args: argparse.Namespace) -> None:
    out = args.out
    write_json(out / "repair_truth.json", bench.repair_truth())
    write_json(out / "detection.json", bench.detection())
    write_json(out / "rules.json", bench.rules_score())
    rows = bench.row_benchmark(args.row_seeds)
    write_json(out / "rows.json", rows)
    data = bench.benchmark(args.incidents, rows)
    write_json(out / "benchmark.json", data)
    (out / "README.md").write_text(results_readme(data, args.incidents), encoding="utf-8")
    print(f"wrote {out / 'README.md'}")


def parser() -> argparse.ArgumentParser:
    top = argparse.ArgumentParser(prog="etl", description=__doc__)
    commands = top.add_subparsers(required=True, metavar="command")

    one = commands.add_parser("run", help="break the pipeline once and watch it")
    one.add_argument("--fault", choices=FAULTS, default="cents")
    one.add_argument("--policy", choices=POLICIES, default="harm_budget")
    one.add_argument("--agent", choices=("dial", "rules"), default="dial")
    one.add_argument("--error", type=float, default=0.5, help="how often the dial agent is wrong")
    one.add_argument("--seed", default="demo")
    one.add_argument("--revert-at", type=int, help="batch where the producer goes back to normal")
    one.set_defaults(do=run_command)

    many = commands.add_parser("bench", help="make the files in results/ again")
    many.add_argument("--incidents", type=int, default=5000)
    many.add_argument("--row-seeds", type=int, default=5)
    many.add_argument("--out", type=Path, default=ROOT / "results")
    many.set_defaults(do=bench_command)
    return top


def main(argv: Sequence[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        args.do(args)
    except ValueError as problem:
        print(f"etl: {problem}", file=sys.stderr)
        return 2
    return 0
