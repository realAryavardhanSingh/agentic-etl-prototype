"""The one function the website calls: a JSON request in, a JSON answer out."""

import dataclasses
import json
from typing import Any

from agentic_etl.engine import Scenario, Trace, run
from agentic_etl.events import is_number
from agentic_etl.faults import FAULTS
from agentic_etl.params import Params
from agentic_etl.policies import POLICIES
from agentic_etl.recordings import SEED
from agentic_etl.replay import gain_limit, ring

RING_STEPS = 60


def handle(request: str) -> str:
    try:
        asked = json.loads(request)
        operation = {"run": _run, "ring": _ring}.get(_get(asked, "op", str))
        if operation is None:
            raise ValueError("op must be run or ring")
        return json.dumps(operation(asked), separators=(",", ":"))
    except (ValueError, RecursionError) as problem:
        return json.dumps({"error": str(problem)})


def _get(asked: Any, name: str, kind: type, default: Any = None) -> Any:
    value = asked.get(name, default) if isinstance(asked, dict) else None
    if value is None and default is None and isinstance(asked, dict) and name == "revert_at":
        return None
    right = is_number(value) if kind is float else type(value) is kind
    if not right:
        raise ValueError(f"{name} is missing or has the wrong type")
    return value


def _run(asked: dict[str, Any]) -> dict[str, Any]:
    fault = _get(asked, "fault", str)
    proposer = _get(asked, "proposer", str, "dial")
    policies = _get(asked, "policies", list)
    if not 1 <= len(policies) <= len(POLICIES) or not all(isinstance(x, str) for x in policies):
        raise ValueError(f"policies takes 1 to {len(POLICIES)} names")
    seed = SEED if proposer == "recorded" else _get(asked, "seed", str)
    if len(seed) > 64:
        raise ValueError("seed is too long")
    error = 0.0 if proposer != "dial" else float(_get(asked, "error", float))
    revert_at = _get(asked, "revert_at", int)
    scenarios = [
        Scenario(fault, name, proposer, error, seed, revert_at=revert_at) for name in policies
    ]
    return {
        "fault": {"name": fault, "title": FAULTS[fault].title, "story": FAULTS[fault].story},
        "proposer": proposer,
        "error_rate": error,
        "revert_at": revert_at,
        "budget": Params().b,
        "planned": Params().b_inner,
        "lanes": [lane(run(s, Params())) for s in scenarios],
    }


def lane(trace: Trace) -> dict[str, Any]:
    """A trace in a small form: one list per column instead of one object per batch."""
    policy = trace.scenario.policy
    columns = [f.name for f in dataclasses.fields(trace.steps[0])]
    return {
        "policy": policy,
        "label": POLICIES[policy](Params()).label,
        "steps": {c: [_short(getattr(s, c)) for s in trace.steps] for c in columns},
        "entries": [
            {"kind": e.kind, "text": e.text, "label": e.label, "data": e.data}
            for e in trace.ledger.entries
        ],
        "totals": dataclasses.asdict(trace.totals) | {"rows_in": trace.rows_in},
        "log_intact": trace.ledger.verify(),
    }


def _short(value: Any) -> Any:
    return round(value, 6) if isinstance(value, float) else value


def _ring(asked: dict[str, Any]) -> dict[str, Any]:
    gain, d = _get(asked, "gain", float), _get(asked, "d", int)
    if not 0 <= gain <= 3 or not 0 <= d <= 8:
        raise ValueError("gain must be between 0 and 3, and d between 0 and 8")
    return {"limit": gain_limit(d), "values": ring(gain, d, RING_STEPS)}
