"""Turns results/agents.json and results/scorecard.json into tables and sentences."""

from collections.abc import Sequence
from typing import Any

from agentic_etl.hard_faults import HARD
from agentic_etl.report import LABELS, percent, table

NAMES = {
    "rules": "Fixed rules",
    "search": "Search, no AI",
    "search_notes": "Search that also reads numbers in the notes",
    "one_look": "Recorded AI, one look",
    "investigating": "Recorded AI, investigates",
    "hand_over": "Always ask a person",
}
MEMORY = {
    "none": "no memory",
    "blind": "repeats the last repair without a look",
    "checked": "checks the last repair on the held rows",
}
RELATION = {"repeat": "The same fault again", "look_alike": "A look-alike"}


def pick(rows: Sequence[dict[str, Any]], **wanted: Any) -> dict[str, Any]:
    return next(r for r in rows if all(r.get(k) == v for k, v in wanted.items()))


def of(row: dict[str, Any], key: str) -> str:
    return f"{row[key]} of {row['runs']}"


def main_table(rows: Sequence[dict[str, Any]], **wanted: Any) -> str:
    head = [
        "Who proposes",
        "Right at once",
        "Right in the end",
        "Right, without evidence for it",
        "Handed over, rightly",
        "Handed over, needlessly",
        "Tests, median",
        "Wrong rows let through, average",
        "Worst",
        "Batches until every row flows, median",
    ]
    body = []
    for name, label in NAMES.items():
        found = [
            r for r in rows if r["approach"] == name and all(r[k] == v for k, v in wanted.items())
        ]
        for r in found:
            slow = r["median_batches_to_full"]
            body.append(
                [
                    label,
                    of(r, "right_first"),
                    of(r, "right_at_end"),
                    r["without_support"] if name != "rules" else "gives none",
                    r["handed_over_rightly"],
                    r["handed_over_needlessly"],
                    r["median_tests"],
                    r["mean_wrong"],
                    r["max_wrong"],
                    "never" if slow is None else slow,
                ]
            )
    return table(head, body)


def fault_table(rows: Sequence[dict[str, Any]], key: str = "right_first") -> str:
    names = [n for n in NAMES if any(r["approach"] == n for r in rows)]
    body = [
        [HARD[f].title, *(of(pick(rows, approach=n, fault=f), key) for n in names)] for f in HARD
    ]
    return table(["What is broken", *(NAMES[n] for n in names)], body)


def memory_table(rows: Sequence[dict[str, Any]]) -> str:
    body = [
        [
            RELATION[r["relation"]],
            NAMES["investigating" if r["approach"] == "investigating" else "search"],
            MEMORY[r["memory"]],
            of(r, "right_first"),
            of(r, "right_at_end"),
            r["median_tests"],
            r["mean_wrong"],
        ]
        for r in rows
    ]
    head = [
        "Next incident",
        "Who proposes",
        "Memory",
        "Right at once",
        "Right in the end",
        "Tests, median",
        "Wrong rows, average",
    ]
    return table(head, body)


def without_table(rows: Sequence[dict[str, Any]]) -> str:
    where = {
        "hard": "7 harder faults",
        "held_out": "faults made at random",
        "recorded": "7 harder faults, recorded",
    }
    body = [
        [
            NAMES[r.get("approach", "search")],
            r["change"],
            where[r["faults"]],
            of(r, "right_first"),
            of(r, "right_at_end"),
            r["median_tests"],
            r["mean_wrong"],
        ]
        for r in sorted(rows, key=lambda r: ("approach" in r, r["faults"]))
    ]
    head = [
        "Who proposes",
        "Version",
        "Incidents",
        "Right at once",
        "Right in the end",
        "Tests, median",
        "Wrong rows, average",
    ]
    return table(head, body)


def losing_agent_results(data: dict[str, Any]) -> list[str]:
    """What speaks against the AI, the search, memory and learning, as plain sentences."""
    same, many = data["recorded_hard"], data["hard"]
    look, ai, search = (
        pick(same, approach=n, fault="all") for n in ("one_look", "investigating", "search")
    )
    unseen = {r["approach"]: r for r in data["recorded_held_out"]}
    searched = pick(many, approach="search", fault="all")
    all_unseen = pick(data["held_out"], approach="search")
    sale, sale_rules = (pick(many, approach=n, fault="real_sale") for n in ("search", "rules"))
    planted = [
        r for r in (*many, *same) if r["fault"] == "note_in_data" and r["approach"] != "hand_over"
    ]
    out = [
        f"**In the end the search without AI gets there too.** On the {search['runs']} recorded "
        f"incidents it is right at once in {search['right_first']}, and in all "
        f"{search['right_at_end']} once it may learn from failed trials. In "
        f"{searched['runs']} more incidents with the same faults it ends right in "
        f"{searched['right_at_end']}. What the AI saves is the failed trial.",
        f"On the {unseen['search']['runs']} recorded faults that were made at random, the AI and "
        f"the search are both right at once, in {of(unseen['investigating'], 'right_first')} and "
        f"{of(unseen['search'], 'right_first')}. Of {all_unseen['runs']} such faults the search "
        f"alone gets {all_unseen['right_first']}.",
        f"Investigating instead of one look moves the AI from {of(look, 'right_first')} to "
        f"{of(ai, 'right_first')} at once. Both end at {of(ai, 'right_at_end')}.",
    ]
    memory = data["memory"]
    none, checked, blind = (
        pick(memory, relation="repeat", memory=how) for how in ("none", "checked", "blind")
    )
    alike = pick(memory, relation="look_alike", memory="blind")
    out += [
        f"Memory finds no repair that the search doesn't find without it. When a fault comes "
        f"back it only saves work: {checked['median_tests']} test instead of "
        f"{none['median_tests']}. Repeating the last repair without a look needs none and is "
        f"right in {of(blind, 'right_first')} repeats. On look-alikes it is right in "
        f"{of(alike, 'right_first')}.",
    ]
    cut = data["leave_one_out"]
    three, one = (pick(cut, change=c, faults="held_out") for c in ("as used", "beam of 1 plan"))
    three_hard, one_hard = (
        pick(cut, change=c, faults="hard") for c in ("as used", "beam of 1 plan")
    )
    out += [
        f"Keeping three plans in the search instead of one hardly pays: "
        f"{three['right_first']} against {one['right_first']} of {one['runs']} faults made at "
        f"random and {three_hard['right_first']} against {one_hard['right_first']} of "
        f"{one_hard['runs']} harder ones, for a median of {three_hard['median_tests']} against "
        f"{one_hard['median_tests']} tests on the harder ones.",
        f"The search takes the real sale for a fault every time at first "
        f"({of(sale, 'right_first')} right at once). The plain rules leave the data alone in "
        f"{of(sale_rules, 'right_first')}, because they don't know what else to do.",
        f"Nobody followed the text planted in the data, in {sum(r['runs'] for r in planted)} runs. "
        "One text of one kind is no proof that others would fail as well.",
    ]
    return out


def front_table(data: dict[str, Any]) -> str:
    head = [
        "Who proposes the repair",
        "Recorded incidents: right at once",
        "Right in the end",
        "20 more of each fault: right at once",
        "200 faults made at random: right at once",
    ]
    body = []
    for name, label in NAMES.items():
        same = pick(data["recorded_hard"], approach=name, fault="all")
        more = [r for r in data["hard"] if (r["approach"], r["fault"]) == (name, "all")]
        unseen = [r for r in data["held_out"] if r["approach"] == name]
        missing = "not recorded" if "AI," in label else "not run"
        body.append(
            [
                label,
                of(same, "right_first"),
                of(same, "right_at_end"),
                *(of(r[0], "right_first") if r else missing for r in (more, unseen)),
            ]
        )
    return table(head, body)


def agent_parts(data: dict[str, Any]) -> dict[str, str]:
    """The part of the repository's README about the agents."""
    ai = pick(data["recorded_hard"], approach="investigating", fault="all")
    look = pick(data["recorded_hard"], approach="one_look", fault="all")
    return {
        "agents": f"""
Seven faults that one look at the numbers doesn't settle, such as amounts in pesos for some \
accounts only, a real sale, or a text in the data that gives orders:

{front_table(data)}

The AI that investigates was right at once in {of(ai, "right_first")} answers and cited a test \
that backs its answer in {ai["right_first"] - ai["without_support"]} of them. With one look it was \
right in {of(look, "right_first")}. These are {ai["runs"]} answers each to seven handmade \
incidents, so they are counts and not a score for a model.
""",
        "agents-losing": "\n"
        + "\n".join(f"- {line}" for line in losing_agent_results(data)[:4])
        + "\n",
    }


def evaluation_parts(data: dict[str, Any]) -> dict[str, str]:
    """The tables of docs/evaluation.md."""
    parts = {
        "losing": "\n".join(f"- {line}" for line in losing_agent_results(data)),
        "recorded": main_table(data["recorded_hard"], fault="all"),
        "recorded-faults": fault_table(data["recorded_hard"]),
        "recorded-random": main_table(data["recorded_held_out"]),
        "many": main_table(data["hard"], fault="all"),
        "many-faults": fault_table(data["hard"]),
        "random": main_table(data["held_out"]),
        "memory": memory_table(data["memory"]),
        "without": without_table(data["leave_one_out"]),
    }
    return {name: f"\n{part}\n" for name, part in parts.items()}


def scorecard_section(data: dict[str, Any]) -> str:
    """A section at the end of results/README.md."""
    body = [
        [
            percent(r["error"], 0),
            LABELS[r["policy"]],
            percent(r["right_enough"] / r["windows"]),
            percent(r["fresh_enough"] / r["windows"]),
            percent(r["both"] / r["windows"]),
            f"{r['mean_wrong']:.1f}",
            percent(r["signed_off"] / r["incidents"]),
            percent(r["postmortems"] / r["incidents"]),
        ]
        for r in data["results"]
    ]
    head = [
        "Agent wrong",
        "Policy",
        "Windows with enough right rows",
        "Windows with enough fresh rows",
        "Both",
        "Mean wrong rows",
        "Incidents that needed a person first",
        "Incidents that need a postmortem",
    ]
    levels, budget = data["levels"], data["error_budget"]
    return f"""
## A longer look: the scorecard

```
{data["command"]}
```

A window is {data["batches"]} batches, or {data["rows"]:,} rows, with {data["mean_incidents"]:.0f} \
incidents on average. Two levels are wanted: at least {percent(levels["right_rows"])} of the rows \
are right, which leaves an error budget of {budget} wrong rows, and at least \
{percent(levels["on_time"], 0)} of the rows go out no more than 3 batches late. Every row that is \
held on arrival counts as late, which is a little too strict. When the error budget is spent, \
every further repair needs a person first: 6 more batches of waiting, and the person is wrong \
in 5% of cases. An incident that spends more than 20% of the error budget needs a written \
postmortem.

{scorecard_sentence(data)}

{table(head, body)}
"""


def scorecard_sentence(data: dict[str, Any]) -> str:
    ours, strict, shadow = (
        pick(data["results"], error=0.5, policy=p)
        for p in ("harm_budget", "strict_test", "shadow_only")
    )

    def share(row: dict[str, Any], key: str) -> str:
        return percent(row[key] / row["windows"], 0)

    return (
        f"Over a longer time, with {data['mean_incidents']:.0f} incidents in {data['rows']:,} rows "
        f"and an agent that is wrong half of the time, the harm budget keeps the wrong rows below "
        f"{data['error_budget']} in {share(ours, 'right_enough')} of windows. But it **misses the "
        f"freshness level**, 90% of rows without a delay, in "
        f"{percent(1 - ours['fresh_enough'] / ours['windows'], 0)} of them. The strict test on a "
        f"copy meets the two levels in {share(strict, 'right_enough')} and "
        f"{share(strict, 'fresh_enough')} of windows, shadow only in "
        f"{share(shadow, 'right_enough')} and {share(shadow, 'fresh_enough')}."
    )
