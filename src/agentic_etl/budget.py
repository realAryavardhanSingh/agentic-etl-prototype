"""The harm budget: how many rows may a repair on trial touch?

For the candidate on trial, `upper` is the highest share of wrong rows that the audits
still allow. The controller keeps

    room = b_inner - (closed accounts) - (rows released) * upper

at or above zero, whatever the audits say, and spends only a share of it per batch.
"""

from agentic_etl.evidence import bounds
from agentic_etl.params import Params


class HarmBudget:
    name = "harm_budget"
    label = "Harm budget"

    def __init__(self, p: Params) -> None:
        self.p = p
        self.state = "trial"  # then "promoted" or "escalated"
        self.candidate = 0
        self.closed = 0.0
        self._open_account()

    def _open_account(self) -> None:
        self.audited = self.wrong = self.released = 0
        self.lower, self.upper = 0.0, 1.0

    @property
    def room(self) -> float:
        return self.p.b_inner - self.closed - self.released * self.upper

    def arrive(self, candidate: int, audited: int, wrong: int) -> str | None:
        """Book audit results that have reached us. Says "promote", "reject" or "escalate"
        if they decide something. Results for an earlier candidate change nothing."""
        if not 0 <= wrong <= audited:
            raise ValueError("wrong must be between 0 and audited")
        if self.state != "trial" or candidate != self.candidate:
            return None
        self.audited += audited
        self.wrong += wrong
        alpha = self.p.alpha / self.p.candidates
        low, high = bounds(self.audited, self.wrong, alpha, self.p.prior)
        self.lower, self.upper = max(self.lower, low), min(self.upper, high)
        if self.lower > self.p.theta_ok:
            return self._reject()
        if self.upper <= self.p.theta_ok:
            self.state = "promoted"
            return "promote"
        return None

    def _reject(self) -> str:
        self.closed += self.released * self.upper
        self.candidate += 1
        self._open_account()
        if self.candidate < self.p.candidates:
            return "reject"
        self.state = "escalated"
        return "escalate"

    def release(self, rows: int) -> int:
        """How many of these rows may go out in this batch. Books them."""
        if self.state == "promoted":
            return rows
        if self.state == "escalated" or self.audited == 0:
            return 0
        allowed = min(rows, max(0, int(self.p.gamma * self.room / self.upper)))
        self.released += allowed
        return allowed
