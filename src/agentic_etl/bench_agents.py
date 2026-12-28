"""How good are the agents' answers? Reads the answer key, so no agent may import it."""

from agentic_etl.faults import Fault
from agentic_etl.hard_faults import every_fault
from agentic_etl.investigation import Verdict
from agentic_etl.repairs import Plan, measure

MOST_WRONG = 0.01
RECOVERED = 0.95  # of the rows that the right repair brings back


def judge(fault: Fault, verdict: Verdict, seed: str = "score") -> bool:
    """Is the first proposal right, or the handover where nothing can be repaired?"""
    if fault.right is None or not verdict.proposals:
        return fault.right is None and verdict.kind == "hand_over"
    return right_plan(fault, verdict.proposals[0].plan, seed)


def right_plan(fault: Fault, plan: Plan, seed: str = "score") -> bool:
    if fault.right is None:
        return False
    possible, _ = _measured(fault.name, fault.right, seed)
    usable, wrong = _measured(fault.name, plan, seed)
    return wrong <= MOST_WRONG and usable >= RECOVERED * possible


_seen: dict[tuple[str, str, str], tuple[float, float]] = {}


def _measured(name: str, plan: Plan, seed: str) -> tuple[float, float]:
    key = (name, repr(plan), seed)
    if key not in _seen:
        _seen[key] = measure(plan, every_fault(name), seed, 5000)
    return _seen[key]
