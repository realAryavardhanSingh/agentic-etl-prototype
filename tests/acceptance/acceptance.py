"""What the project promises, one file for each promise, on real runs of the engine."""

from agentic_etl.engine import Scenario, Trace, run
from agentic_etl.ledger import Entry
from agentic_etl.params import Params
from agentic_etl.recordings import SEED

P = Params()


def go(
    fault, agent, *, error=0.0, policy="harm_budget", seed=None, investigator=None, **more
) -> Trace:
    seed = seed or (SEED if agent == "recorded" else "promise")
    scenario = Scenario(fault, policy, agent, error, seed, learn=True, **more)
    return run(scenario, P, investigator=investigator)


def entries(trace: Trace, kind: str) -> list[Entry]:
    return [e for e in trace.ledger.entries if e.kind == kind]
