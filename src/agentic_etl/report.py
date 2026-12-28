"""Turns results/benchmark.json into the tables of results/README.md."""

from collections.abc import Sequence
from typing import Any

from agentic_etl.params import Params
from agentic_etl.policies import POLICIES

LABELS = {name: make(Params()).label for name, make in POLICIES.items()}
# Mean wrong rows at 50% error in the throwaway prototype that came before this code
PROTOTYPE = {
    "copy_test": 118.0,
    "strict_test": 10.0,
    "fixed_canary": 174.6,
    "shadow_only": 0.0,
    "harm_budget": 11.5,
}


def table(head: Sequence[str], rows: Sequence[Sequence[object]]) -> str:
    lines = [head, ["---"] * len(head), *rows]
    return "\n".join("| " + " | ".join(map(str, line)) + " |" for line in lines)


def percent(share: float, digits: int = 1) -> str:
    return f"{100 * share:.{digits}f}%"


def cell(data: dict[str, Any], part: str, error: float, policy: str) -> dict[str, Any]:
    return next(r for r in data[part] if (r["error"], r["policy"]) == (error, policy))


def policy_table(data: dict[str, Any], part: str, errors: Sequence[float]) -> str:
    head = [
        "Agent wrong",
        "Policy",
        "Mean wrong rows",
        "95th percentile",
        "Worst",
        "Trials over 100",
        "Wrong repair promoted",
        "Batches until all rows flow",
        "Rows held",
    ]
    rows = []
    for error in errors:
        for policy in LABELS:
            r = cell(data, part, error, policy)
            batches = r["median_batches_to_full"]
            rows.append(
                [
                    percent(error, 0),
                    LABELS[policy],
                    f"{r['mean_wrong']:.1f}",
                    r["p95_wrong"],
                    f"{r['max_wrong']:,}",
                    percent(r["trials_over_budget"], 2),
                    percent(r["wrong_promoted"]),
                    "never" if batches is None else batches,
                    f"{r['rows_held']:,}",
                ]
            )
    return table(head, rows)


def losing_results(data: dict[str, Any]) -> list[str]:
    """What speaks against the harm budget, as plain sentences."""

    def of(part: str, error: float, policy: str, key: str) -> Any:
        return cell(data, part, error, policy)[key]

    slow, fast = (
        of("mixed", 0.0, name, "median_batches_to_full") for name in ("harm_budget", "copy_test")
    )
    strict_most, our_most = (
        of("mixed", 0.5, n, "p95_wrong") for n in ("strict_test", "harm_budget")
    )
    upto = f"at most {strict_most:,}" if strict_most else "no"
    strict_worst, our_worst = (
        of("mixed", 0.5, n, "max_wrong") for n in ("strict_test", "harm_budget")
    )
    budget_held, shadow_held = (
        of("mixed", 0.0, n, "rows_held") for n in ("harm_budget", "shadow_only")
    )
    reverts = [r for r in data["revert"] if r["policy"] == "harm_budget"]
    shares = [r["trials_over_budget"] for r in reverts if r["error"] > 0]
    over = [r["revert_at"] for r in data["revert_times"] if r["trials_over_budget"] == 1]
    most = max(r["max_wrong_in_trial"] for r in data["revert_times"])
    after = of("revert", 0.0, "harm_budget", "mean_wrong")
    fine = next(r for r in data["adversary"] if r["rows_wrong"] == 0.005)
    rows_strict, rows_ours = (
        of("rows", 1.0, n, "mean_wrong") for n in ("strict_test", "harm_budget")
    )
    return [
        f"A good repair takes {slow} batches to reach every row. One test on a copy needs {fast}.",
        "In an ordinary incident the strict test on a copy is cleaner. With an agent that is "
        f"wrong half of the time, 95 of 100 incidents end with {upto} wrong rows, "
        f"against up to {our_most:,} with the harm budget. The rare miss is what costs: its worst "
        f"incident has {strict_worst:,} against {our_worst:,}.",
        "In the runs that repair generated rows one by one, with an agent that is always wrong, "
        f"the strict test lets {rows_strict:.1f} wrong rows through on average and the "
        f"harm budget {rows_ours:.1f}.",
        "Shadow only lets no wrong row through while a repair is on trial. The price is "
        f"{shadow_held / budget_held:.1f} times as many held rows when the agent is right.",
        "If the producer changes the data again in the middle of a trial, the budget no longer "
        "holds. When a right repair is on trial, many rows already flow: a change in batches "
        f"{over[0]} to {over[-1]} sent more than 100 wrong rows out in every trial, up to "
        f"{most:,}. When the agent is wrong at least sometimes and the change comes at batch "
        f"{data['revert_at']}, {percent(min(shares))} to {percent(max(shares))} of trials do.",
        "If the change comes after a good repair was promoted, about "
        f"{after:,.0f} wrong rows go out before the audit watch stops them. That holds for "
        "every policy here.",
        "A repair that is 0.5% wrong would be acceptable, but only "
        f"{percent(fine['promoted'])} of such repairs are promoted within "
        f"{data['params']['horizon']} batches.",
    ]


def short_table(data: dict[str, Any], error: float) -> str:
    """The table on the front page. The strict test, cleaner in most incidents, is second."""
    order = (
        "harm_budget",
        "strict_test",
        "copy_test",
        "fixed_canary",
        "apply_at_once",
        "shadow_only",
    )
    head = [
        "How repairs are handled",
        "Wrong rows let through, average",
        "95 of 100 incidents stay at or below",
        "Worst incident",
        "Incidents where a wrong repair was accepted",
        "Batches until a good repair reaches every row",
    ]
    rows = []
    for policy in order:
        r = cell(data, "mixed", error, policy)
        name = f"**{LABELS[policy]}**" if policy == "harm_budget" else LABELS[policy]
        batches = cell(data, "mixed", 0.0, policy)["median_batches_to_full"]
        rows.append(
            [
                name,
                f"{r['mean_wrong']:.1f}",
                f"{r['p95_wrong']:,}",
                f"{r['max_wrong']:,}",
                percent(r["wrong_promoted"]),
                batches,
            ]
        )
    return table(head, rows)


def front_page_parts(data: dict[str, Any], recorded: dict[str, Any]) -> dict[str, str]:
    """The parts of the repository's README that hold numbers."""
    error = 0.5
    ours, strict = (cell(data, "mixed", error, n) for n in ("harm_budget", "strict_test"))
    limit = max(r["trials_over_budget"] for r in data["adversary"])
    grid = max(r["trials_over_budget"] for r in data["settings_grid"])
    results = f"""
An agent that is wrong half of the time, {ours["incidents"]:,} incidents of up to \
{data["params"]["n"] * data["params"]["horizon"]:,} rows, the same ones for every line:

{short_table(data, error)}

In most incidents the strict test lets fewer wrong rows through than the harm budget, which \
always spends a little to learn. Its problem is the rare miss: when it accepts a wrong repair, up \
to {strict["max_wrong"]:,} wrong rows follow. The harm budget's worst incident was \
{ours["max_wrong"]:,}.

The promise is that at most {200 * data["params"]["alpha"]:.0f}% of trials let more than \
{data["params"]["b"]} wrong rows out, as long as the fault stays the same. The highest share \
measured was {percent(limit, 2)}, and {percent(grid, 2)} over a grid of \
{len(data["settings_grid"])} settings. Every number comes from generated data, and \
`{data["command"]}` makes them again.
"""
    return {
        "results": results,
        "losing": "\n" + "\n".join(f"- {line}" for line in losing_results(data)) + "\n",
        "recorded": f"Its top proposal was right in {recorded['first_right']} of "
        f"{recorded['answers']} answers. The evidence made that easy, and "
        f"{len(recorded['faults'])} faults are far too few to rate a model.",
    }


def fill_front_page(text: str, parts: dict[str, str]) -> str:
    for name, part in parts.items():
        start, end = f"<!-- {name}:start -->", f"<!-- {name}:end -->"
        before, rest = text.split(start)
        text = before + start + part + end + rest.split(end)[1]
    return text


def results_readme(data: dict[str, Any], incidents: int) -> str:
    adversary = max(r["trials_over_budget"] for r in data["adversary"])
    grid = max(data["settings_grid"], key=lambda r: r["trials_over_budget"])
    before = [
        [LABELS[n], f"{old:.1f}", f"{cell(data, 'mixed', 0.5, n)['mean_wrong']:.1f}"]
        for n, old in PROTOTYPE.items()
    ]
    row_head = [
        "Agent wrong",
        "Policy",
        "Runs",
        "Mean wrong rows",
        "Worst",
        "Wrong repair promoted",
    ]
    row_rows = [
        [
            percent(r["error"], 0),
            LABELS[r["policy"]],
            r["runs"],
            f"{r['mean_wrong']:.1f}",
            f"{r['max_wrong']:,}",
            percent(r["wrong_promoted"]),
        ]
        for r in data["rows"]
    ]
    worst_case = table(
        ["Rows wrong", "Trials", "Over 100", "Mean wrong rows", "Worst"],
        [
            [
                percent(r["rows_wrong"]),
                f"{r['trials']:,}",
                percent(r["trials_over_budget"], 2),
                r["mean_wrong_in_trial"],
                r["max_wrong_in_trial"],
            ]
            for r in data["adversary"]
        ],
    )
    rows_each = data["params"]["n"] * data["params"]["horizon"]
    others = f"a grid of {len(data['settings_grid'])} settings"
    losing = "\n".join(f"- {line}" for line in losing_results(data))
    return f"""# Results

This file is written by the benchmark. Don't edit it by hand.

```
{data["command"]}
```

Every number comes from generated data with fixed seeds, so the command gives the same numbers
again. The seeds are the strings `sweep/0`, `sweep/1` and so on for the count model, `adversary/...`
for the worst case, and `rows/0`, `rows/1` and so on for the runs on rows. The scores of the
recorded answers come from `uv run etl record --score`.

## What speaks against the harm budget

{losing}

## All policies on the same incidents

{incidents:,} incidents for each line, {rows_each:,} rows each.
A wrong repair leaves 100%, 30%, 10%, 5% or 2% of rows wrong.

"Trials over 100" counts wrong rows during the trial only. The tests on a copy release nothing
then, so their wrong rows all come after a wrong promotion.

{policy_table(data, "mixed", ERRORS_SHOWN)}

## Repairs that are only a little wrong

The same, but a wrong repair leaves 1.5%, 2%, 3% or 5% of rows wrong.

{policy_table(data, "subtle", ERRORS_SHOWN)}

## Does the limit hold?

The promise is that at most 5% of trials let more than {data["params"]["b"]} wrong rows out, as
long as the fault stays the same during the trial. With three equally bad repairs in a row, the
highest share measured was {percent(adversary, 2)}. Over {others} it was
{percent(grid["trials_over_budget"], 2)}.

{worst_case}

## The same picture on generated rows

The runs above only count rows. These repair generated rows, for the 12 faults the sensors can see.

{table(row_head, row_rows)}

## Compared with the prototype

Mean wrong rows with an agent that is wrong half of the time.

{table(["Policy", "Prototype", "Now"], before)}

Four things changed. The prototype left out the rows that were held during a trial. They go out
after a repair is accepted, so an accepted wrong repair now costs more.
The prototype charged the tests on a copy and the canary one batch more than
the harm budget for the same audit delay, so they now decide after 12 batches instead of 13.
Audits that are still on their way when a repair is promoted now count for the audit watch, which
stops bad repairs sooner. And all policies now get the same audit results, not only the same
repairs.
"""


ERRORS_SHOWN = (0.0, 0.5, 1.0)
