"""Round 2 may add to what round 1 published, never change it."""

import json

import pytest

from agentic_etl.bench import VISIBLE, recorded_bundle
from agentic_etl.cli import trace_requests
from agentic_etl.recordings import FOLDER, sha256, to_text
from agentic_etl.web_api import handle

ROOT = FOLDER.parent
KNOWN = json.loads((ROOT / "tests" / "round_one.json").read_text(encoding="utf-8"))
PAGE_KEYS = ("fault", "proposer", "error_rate", "revert_at", "budget", "planned")
LANE_KEYS = ("policy", "label", "steps", "entries", "totals", "log_intact")


def digest(trace):
    old = {key: trace[key] for key in PAGE_KEYS}
    old["lanes"] = [{key: lane[key] for key in LANE_KEYS} for lane in trace["lanes"]]
    return sha256(json.dumps(old, sort_keys=True))


@pytest.mark.parametrize("name", KNOWN["files"])
def test_a_file_of_round_one_is_the_same(name):
    assert sha256((ROOT / name).read_text(encoding="utf-8")) == KNOWN["files"][name]


@pytest.mark.parametrize("name", KNOWN["traces"])
def test_a_committed_run_keeps_its_old_keys(name):
    trace = json.loads((ROOT / "site" / "traces" / f"{name}.json").read_text(encoding="utf-8"))
    assert digest(trace) == KNOWN["traces"][name]


@pytest.mark.parametrize("fault", ["cents", "clock_shift"])
def test_a_fresh_run_is_the_same(fault):
    for name, request in trace_requests(fault).items():
        assert digest(json.loads(handle(json.dumps(request)))) == KNOWN["traces"][name]


def test_a_fresh_bundle_is_the_same():
    for fault in VISIBLE:
        committed = (FOLDER / "bundles" / f"{fault}.json").read_text(encoding="utf-8")
        assert to_text(recorded_bundle(fault)) == committed
