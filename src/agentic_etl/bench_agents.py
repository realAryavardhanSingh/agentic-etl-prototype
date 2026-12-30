"""How good are the agents' answers? Reads the answer key, so no agent may import it."""

from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from agentic_etl.engine import Scenario, run
from agentic_etl.faults import Fault
from agentic_etl.hard_faults import HARD, every_fault
from agentic_etl.investigation import Verdict
from agentic_etl.memory import CaseFile
from agentic_etl.params import Params
from agentic_etl.recordings import FOLDER, SEED, RecordedInvestigator
from agentic_etl.repairs import Plan, measure

MOST_WRONG = 0.01
RECOVERED = 0.95  # of the rows that the right repair brings back


RUNS = 3
RECORDED_HELD_OUT = range(8)
LATER = f"{SEED}/later"  # seed of an incident that comes after a remembered one
PAIRS = (  # an incident, and one that sets off the same sensors for another reason
    ("clock_shift", "clock_phones"),
    ("cents", "pesos_old_accounts"),
    ("amount_text", "text_then_quarter"),
)


@dataclass(frozen=True)
class Recording:
    """One incident that a language model has worked on."""

    kind: str  # folder: "investigations" or "one_look"
    fault: str
    run: int = 1
    after: str | None = None  # the incident that is in its memory

    @property
    def key(self) -> str:
        return f"{self.fault}{f'-after-{self.after}' if self.after else ''}-{self.run}"

    @property
    def scenario(self) -> Scenario:
        proposer = "one_look" if self.kind == "one_look" else "recorded"
        seed, cases = (LATER, memory_of(self.after)) if self.after else (SEED, CaseFile())
        return Scenario(
            self.fault,
            "harm_budget",
            proposer,
            0.0,
            seed,
            recording=self.run,
            learn=True,
            cases=cases,
        )


@lru_cache(8)
def memory_of(fault: str) -> CaseFile:
    """What the pipeline remembers after the recorded agent has repaired this fault."""
    trace = run(Scenario(fault, "harm_budget", "recorded", 0.0, SEED), Params())
    return trace.cases


def recordings() -> list[Recording]:
    """Everything to record: all faults once, then all faults again."""
    out = []
    for number in range(1, RUNS + 1):
        for kind in ("investigations", "one_look"):
            out += [Recording(kind, fault, number) for fault in HARD]
        if number == 1:
            out += [Recording("investigations", f"held_out_{i}") for i in RECORDED_HELD_OUT]
            for first, alike in PAIRS:
                out += [Recording("investigations", fault, after=first) for fault in (first, alike)]
    return out


def open_step(item: Recording, folder: Path = FOLDER) -> tuple[int, str] | None:
    """The first question of this recording that has no answer yet, with its number."""
    scenario = item.scenario
    rounds = {"rounds": 0} if item.kind == "one_look" else {}
    agent = RecordedInvestigator(folder / item.kind, item.run, **rounds)
    run(scenario, Params(), investigator=agent)
    return (agent.step, agent.unanswered) if agent.unanswered else None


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
