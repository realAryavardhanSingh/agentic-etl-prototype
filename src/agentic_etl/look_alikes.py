"""Pairs of incidents that set off the same sensors, and the memory that one of them leaves."""

from functools import lru_cache

from agentic_etl.engine import Scenario, run
from agentic_etl.memory import CaseFile
from agentic_etl.params import Params
from agentic_etl.recordings import SEED

LATER = f"{SEED}/later"  # seed of an incident that comes after a remembered one
PAIRS = (  # an incident, and one that sets off the same sensors for another reason
    ("clock_shift", "clock_phones"),
    ("cents", "pesos_old_accounts"),
    ("amount_text", "text_then_quarter"),
)


@lru_cache(8)
def memory_of(fault: str) -> CaseFile:
    """What the pipeline remembers after the recorded agent has repaired this fault."""
    trace = run(Scenario(fault, "harm_budget", "recorded", 0.0, SEED), Params())
    return trace.cases


def remembered(fault: str, memory: str) -> str | None:
    """The incident that is in the memory when this one comes, as far as answers are recorded."""
    pairs = {"same": {a: a for a, _ in PAIRS}, "look_alike": {b: a for a, b in PAIRS}}
    if memory == "none":
        return None
    if memory not in pairs:
        raise ValueError("memory must be none, same or look_alike")
    if fault not in pairs[memory]:
        raise ValueError("no answer is recorded for this fault with this memory")
    return pairs[memory][fault]
