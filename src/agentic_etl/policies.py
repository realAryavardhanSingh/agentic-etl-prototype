"""The harm budget and the policies it is compared with.

All share one protocol, so the simulator and the engine can't treat them differently.
"""

import dataclasses
from collections.abc import Callable
from typing import Protocol

from agentic_etl.budget import HarmBudget
from agentic_etl.params import Params


class Policy(Protocol):
    name: str
    label: str
    state: str
    candidate: int

    def arrive(self, candidate: int, audited: int, wrong: int) -> str | None: ...
    def release(self, rows: int) -> int: ...


class ApplyAtOnce:
    """Believe the agent."""

    name = "apply_at_once"
    label = "Apply at once"

    def __init__(self, p: Params) -> None:
        self.state, self.candidate = "promoted", 0

    def arrive(self, candidate: int, audited: int, wrong: int) -> str | None:
        return None

    def release(self, rows: int) -> int:
        return rows


class CopyTest:
    """One test on a copy. Accept if at most `tolerance` of the audited rows is wrong."""

    share = 0.0

    def __init__(
        self,
        p: Params,
        audits: int = 300,
        tolerance: float = 0.10,
        name: str = "copy_test",
        label: str = "One test on a copy",
    ) -> None:
        self.p, self.audits, self.tolerance = p, audits, tolerance
        self.name, self.label = name, label
        self.state, self.candidate = "trial", 0
        self.audited = self.wrong = 0

    def arrive(self, candidate: int, audited: int, wrong: int) -> str | None:
        if self.state != "trial" or candidate != self.candidate:
            return None
        self.audited += audited
        self.wrong += wrong
        if self.audited < self.audits:
            return None
        if self.wrong <= self.tolerance * self.audited:
            self.state = "promoted"
            return "promote"
        self.candidate += 1
        self.audited = self.wrong = 0
        if self.candidate < self.p.candidates:
            return "reject"
        self.state = "escalated"
        return "escalate"

    def release(self, rows: int) -> int:
        shares = {"trial": self.share, "promoted": 1.0, "escalated": 0.0}
        return int(rows * shares[self.state])


class FixedCanary(CopyTest):
    """Let a fixed share of rows through for a fixed number of batches, then decide."""

    def __init__(
        self, p: Params, share: float = 0.10, window: int = 10, tolerance: float = 0.01
    ) -> None:
        super().__init__(p, window * p.m, tolerance, "fixed_canary", "Fixed 10% canary")
        self.share = share


class ShadowOnly(HarmBudget):
    """The same evidence as the harm budget, but nothing goes out until it is in."""

    name = "shadow_only"
    label = "Shadow only"

    def __init__(self, p: Params) -> None:
        super().__init__(dataclasses.replace(p, gamma=0.0))


def strict_test(p: Params) -> CopyTest:
    return CopyTest(p, tolerance=0.01, name="strict_test", label="One strict test on a copy")


POLICIES: dict[str, Callable[[Params], Policy]] = {
    "apply_at_once": ApplyAtOnce,
    "copy_test": CopyTest,
    "strict_test": strict_test,
    "fixed_canary": FixedCanary,
    "shadow_only": ShadowOnly,
    "harm_budget": HarmBudget,
}
