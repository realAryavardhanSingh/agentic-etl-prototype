"""The one function the website calls: a JSON request in, a JSON answer out."""

import dataclasses
import json
from typing import Any

from agentic_etl.engine import Scenario, Trace, arriving, run
from agentic_etl.events import CONTRACT, is_number
from agentic_etl.handoff import Decision
from agentic_etl.hard_faults import every_fault, known_fault
from agentic_etl.look_alikes import LATER, memory_of, remembered
from agentic_etl.memory import CaseFile
from agentic_etl.params import Params
from agentic_etl.policies import POLICIES
from agentic_etl.recordings import SEED
from agentic_etl.repairs import describe, plan_from_json
from agentic_etl.replay import gain_limit, ring

RING_STEPS = 60
LONGEST_REASON = 200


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
    before = remembered(fault, _get(asked, "memory", str, "none"))
    if before and proposer != "recorded":
        raise ValueError("only the recorded agent has a memory here")
    seed, cases = (LATER, memory_of(before)) if before else (seed, CaseFile())
    decision = _decision(asked.get("decision"), fault, seed)
    scenarios = [
        Scenario(
            fault,
            name,
            proposer,
            error,
            seed,
            revert_at=revert_at,
            cases=cases,
            # the others stand for ways of working that have neither
            learn=name == "harm_budget",
            decision=decision if name == "harm_budget" else None,
        )
        for name in policies
    ]
    broken = every_fault(fault)
    return {
        "fault": {"name": fault, "title": broken.title, "story": broken.story},
        "proposer": proposer,
        "error_rate": error,
        "revert_at": revert_at,
        "remembers": [describe(case.plan) for case in cases.cases],
        "budget": Params().b,
        "planned": Params().b_inner,
        "lanes": [lane(run(s, Params())) for s in scenarios],
    }


def _decision(given: Any, fault: str, seed: str) -> Decision | None:
    """What a person has decided. It is typed in by a visitor, so nothing in it is trusted."""
    if given is None:
        return None
    if not known_fault(fault):
        raise ValueError(f"unknown fault {fault!r}")
    kind, reason = _get(given, "kind", str), _get(given, "reason", str, "")
    if len(reason) > LONGEST_REASON:
        raise ValueError(f"the reason takes at most {LONGEST_REASON} characters")
    plan = given.get("plan")
    if plan is None:
        return Decision(kind, None, reason)
    rows = arriving(fault, seed, Scenario.start, Params().n)[1]
    columns = {*CONTRACT.columns, *(name for row in rows for name in row)}
    return Decision(kind, plan_from_json(plan, columns), reason)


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
        "investigations": [found.to_json() for found in trace.investigations],
        "handoff": trace.handoff.to_json() if trace.handoff else None,
        "budgets": len(trace.wrong_in_budget),
    }


def _short(value: Any) -> Any:
    return round(value, 6) if isinstance(value, float) else value


def _ring(asked: dict[str, Any]) -> dict[str, Any]:
    gain, d = _get(asked, "gain", float), _get(asked, "d", int)
    if not 0 <= gain <= 3 or not 0 <= d <= 8:
        raise ValueError("gain must be between 0 and 3, and d between 0 and 8")
    return {"limit": gain_limit(d), "values": ring(gain, d, RING_STEPS)}
