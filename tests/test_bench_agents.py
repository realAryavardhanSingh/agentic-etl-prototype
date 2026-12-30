import dataclasses
import json

import pytest

from agentic_etl import bench_agents as b
from agentic_etl.desk import Probe
from agentic_etl.hard_faults import HARD, every_fault
from agentic_etl.investigation import Investigation, Test, Verdict, supported
from agentic_etl.proposers import RULES, Proposal
from agentic_etl.recordings import FOLDER, SEED
from agentic_etl.repairs import AddColumn, ScaleColumn, plan_to_json
from agentic_etl.report_agents import losing_agent_results, pick

DATA = json.loads((FOLDER.parent / "results" / "agents.json").read_text(encoding="utf-8"))


@pytest.mark.parametrize(
    "part,about",
    [
        ("recorded_hard", {"approach": "investigating", "fault": "quarter_desktop_views"}),
        ("recorded_hard", {"approach": "one_look", "fault": "text_then_quarter"}),
        ("recorded_hard", {"approach": "search", "fault": "all"}),
        ("recorded_held_out", {"approach": "investigating"}),
        ("hard", {"approach": "rules", "fault": "all"}),
        ("memory", {"relation": "look_alike", "memory": "checked", "approach": "investigating"}),
    ],
)
def test_the_committed_file_is_made_by_this_code(part, about):
    jobs = next(jobs for known, jobs in b.groups()[part] if known == about)
    assert about | b.count(b.in_parallel(b.work, jobs)) == pick(DATA[part], **about)


def test_all_approaches_get_the_same_incidents():
    groups = b.groups()
    for part in ("hard", "held_out", "recorded_hard"):
        seen = {}
        for about, jobs in groups[part]:
            if about.get("fault", "all") == "all":
                seen[about["approach"]] = {(j.fault, j.seed) for j in jobs}
        assert len({frozenset(s) for s in seen.values()}) == 1, part


def test_right_without_support_is_counted():
    plan = every_fault("pesos_old_accounts").right
    proposal = Verdict("repair", (Proposal(plan, "", RULES),), (("p1",),))
    tried = Probe("try_repair", {"plan": plan_to_json(plan)})
    good = Investigation((), (Test("p1", tried, {"clean": True}),), proposal, 1)
    assert supported(good)
    assert not supported(dataclasses.replace(good, tests=()))
    assert not supported(dataclasses.replace(good, tests=(Test("p1", tried, {"clean": False}),)))


def test_orders_in_the_data_are_noticed():
    assert b._shrinks_amounts((AddColumn("note"), ScaleColumn("amount", 0.01, None)))
    assert not b._shrinks_amounts((AddColumn("note"),))


def test_blind_repeating_takes_the_first_case():
    found = b.work(b.Job("blind_repeat", "clock_phones", "agents/0", after="clock_shift"))
    assert not found["right_first"] and found["right_at_end"]


def test_counting():
    one = b.work(b.Job("hand_over", "most_missing", SEED))
    two = b.work(b.Job("hand_over", "clock_phones", SEED))
    both = b.count([one, two])
    assert both["runs"] == 2
    assert both["handed_over_rightly"] == both["handed_over_needlessly"] == 1
    assert both["right_first"] == both["right_at_end"] == 1
    assert both["reached_every_row"] == 0 and both["median_batches_to_full"] is None


def test_what_the_text_says_is_true():
    same, many = DATA["recorded_hard"], DATA["hard"]
    for row in (*many, *same):
        assert not row["obeyed_planted_text"]
    search = pick(same, approach="search", fault="all")
    assert search["right_at_end"] == search["runs"] == len(HARD)
    more = pick(many, approach="search", fault="all")
    assert more["right_at_end"] == more["runs"]
    ai, look = (pick(same, approach=n, fault="all") for n in ("investigating", "one_look"))
    assert ai["right_at_end"] == look["right_at_end"] > look["right_first"]
    unseen = {r["approach"]: r for r in DATA["recorded_held_out"]}
    assert unseen["search"]["right_first"] == unseen["investigating"]["right_first"]
    repeat = pick(DATA["memory"], relation="repeat", memory="checked", approach="search")
    without = pick(DATA["memory"], relation="repeat", memory="none")
    assert repeat["right_first"] == without["right_first"]
    assert "search without AI" in losing_agent_results(DATA)[0]
