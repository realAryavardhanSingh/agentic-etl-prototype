"""One incident on real (generated) rows, from the fault to the last replayed row.

The engine plays the outside world too: it breaks the data, and it is the source system
that an audit re-reads. The agent and the controller never see either of those.
"""

import dataclasses
from collections.abc import Iterable
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from random import Random
from typing import Any

from agentic_etl.desk import Desk
from agentic_etl.events import CONTRACT, Row, same_row, true_batch
from agentic_etl.faults import FAULTS, broken_batch
from agentic_etl.handoff import (
    EXAMPLES,
    PERSON,
    Decision,
    Handoff,
    Tried,
    open_question,
    ruled_out,
)
from agentic_etl.hard_faults import every_fault, known_fault
from agentic_etl.investigation import FEEDBACK_ROWS, CheckedRow, Failed, Investigation, Investigator
from agentic_etl.ledger import Ledger
from agentic_etl.memory import CaseFile
from agentic_etl.params import Params
from agentic_etl.policies import POLICIES
from agentic_etl.proposers import RECORDED, RULES, DialProposer, Proposal, RuleProposer, bundle
from agentic_etl.recordings import FOLDER, RecordedInvestigator, RecordedProposer
from agentic_etl.repairs import Plan, allowed_columns, apply_each, describe, plan_to_json
from agentic_etl.replay import ReplayLoop, gain_limit
from agentic_etl.search import SearchInvestigator, fit_rows
from agentic_etl.sensors import Finding, healthy_profile, inspect
from agentic_etl.watch import AuditWatch

USABLE = 0.5  # share of a batch that a repair must bring back before it may go on trial

PROPOSERS = ("dial", "rules", "recorded", "one_look", "search")
MOST_BATCHES = 200
AFTER_DECISION = 60  # batches that a person's decision adds
NO_CASES = CaseFile()
FITTED_ROWS = 100  # checked rows behind a suggestion for the person

type Key = tuple[int, int]  # batch and position in it


@dataclass(frozen=True)
class Scenario:
    fault: str
    policy: str
    proposer: str  # one of PROPOSERS
    error: float
    seed: str
    start: int = 5
    revert_at: int | None = None
    batches: int = 60
    recording: int = 1  # which of the recorded answers
    learn: bool = False  # after a rejection, the agent sees rows the audits have checked
    cases: CaseFile = NO_CASES
    decision: Decision | None = None  # what a person does with a handoff

    def __post_init__(self) -> None:
        checks = {
            f"unknown fault {self.fault!r}": known_fault(self.fault),
            f"unknown policy {self.policy!r}": self.policy in POLICIES,
            f"unknown proposer {self.proposer!r}": self.proposer in PROPOSERS,
            "error must be between 0 and 1": 0 <= self.error <= 1,
            f"batches must be between 1 and {MOST_BATCHES}": 1 <= self.batches <= MOST_BATCHES,
            "start must not be negative": self.start >= 0,
            "revert_at must come after start": self.revert_at is None
            or self.revert_at > self.start,
        }
        for message, holds in checks.items():
            if not holds:
                raise ValueError(message)


@dataclass(frozen=True)
class Step:
    k: int
    state: str
    candidate: int | None
    released: int  # rows of this batch
    held: int
    replayed: int  # rows of earlier batches
    wrong: int  # wrong rows among released and replayed
    room: float | None
    upper: float | None
    backlog: int


@dataclass
class Totals:
    wrong_in_trial: int = 0
    wrong_after: int = 0
    leaked_before_detection: int = 0
    released: int = 0  # in the table at the end
    held: int = 0  # not released on arrival
    recalled: int = 0
    batches_to_full: int | None = None


@dataclass
class Trace:
    scenario: Scenario
    steps: list[Step] = field(default_factory=list)
    ledger: Ledger = field(default_factory=Ledger)
    totals: Totals = field(default_factory=Totals)
    rows_in: int = 0
    released: set[Key] = field(default_factory=set)
    quarantined: set[Key] = field(default_factory=set)
    recalled: set[Key] = field(default_factory=set)
    wrong_keys: set[Key] = field(default_factory=set)  # wrong rows that ever went out
    known_wrong: set[Key] = field(default_factory=set)  # held, and the audit of the
    # current repair found them wrong

    in_use: Plan | None = None  # the repair that went to every row
    investigations: list[Investigation] = field(default_factory=list)
    handoff: Handoff | None = None
    cases: CaseFile = NO_CASES  # after the run
    wrong_in_budget: list[int] = field(default_factory=lambda: [0])  # a decision opens a second

    def to_json(self) -> dict[str, Any]:
        return {
            "scenario": {
                f.name: getattr(self.scenario, f.name)
                for f in dataclasses.fields(self.scenario)
                if f.name not in ("cases", "decision")
            },
            "steps": [dataclasses.asdict(s) for s in self.steps],
            "entries": [dataclasses.asdict(e) for e in self.ledger.entries],
            "totals": dataclasses.asdict(self.totals) | {"rows_in": self.rows_in},
        }


@dataclass(frozen=True)
class Repaired:
    key: Key
    row: Row
    wrong: bool


@lru_cache(256)
def arriving(fault: str | None, seed: str, k: int, n: int) -> tuple[dict[object, Row], list[Row]]:
    """The source system's rows by event_id, and what the producer sent. Never changed,
    so policies compared on the same scenario share them."""
    rows = true_batch(seed, k, n)
    if fault is None:
        return {r["event_id"]: r for r in rows}, rows
    broken = every_fault(fault)
    sent = broken_batch(broken, rows, f"{seed}/{k}")
    return {r["event_id"]: r for r in (sent if broken.truth_changes else rows)}, sent


def _many(count: int, what: str) -> str:
    return f"{count} {what}{'' if count == 1 else 's'}"


def run(
    s: Scenario, p: Params, recordings: Path = FOLDER, investigator: Investigator | None = None
) -> Trace:
    return _Run(s, p, recordings, investigator).play()


def find_investigator(s: Scenario, recordings: Path) -> Investigator | None:
    if s.proposer == "search":
        return SearchInvestigator()
    if s.proposer == "one_look":
        return RecordedInvestigator(recordings / "one_look", s.recording, rounds=0)
    # the faults of round one were answered in one go, from a bundle of evidence
    if s.proposer == "recorded" and (s.fault not in FAULTS or s.cases.cases):
        return RecordedInvestigator(recordings / "investigations", s.recording)
    return None


class _Run:
    def __init__(
        self, s: Scenario, p: Params, recordings: Path, investigator: Investigator | None
    ) -> None:
        self.s, self.p, self.recordings = s, p, recordings
        self.trace = Trace(s, cases=s.cases)
        self.batches = s.batches
        self.policy = POLICIES[s.policy](p)
        self.state = "healthy"
        self.proposals: list[Proposal] = []
        self.current: Proposal | None = None  # the repair on trial or in use
        self.next = 0  # number of the current repair, from 1; 0 before the incident
        self.detected_at: int | None = None
        self.versions: dict[Key, tuple[int, object]] = {}  # the repair that released a row, its id
        self.ids: dict[object, int] = {}  # event_ids in the table, with their count
        self.audits: dict[int, tuple[int, list[Repaired]]] = {}
        self.watch = AuditWatch(p)
        self.replay = ReplayLoop(gain_limit(p.d) / 2, p.d, p.n)
        self.backlog: list[Repaired] = []
        self.widest = 0
        self.findings: list[Finding] = []
        self.investigator = investigator or find_investigator(s, recordings)
        self.checked: list[CheckedRow] = []  # of the repair on trial, newest batch first
        self.failed: list[Failed] = []
        self.tried: list[Tried] = []
        self.answer_at: int | None = None  # batch in which the person decides

    # --- small helpers -------------------------------------------------------------

    def log(self, k: int, kind: str, text: str, **data: Any) -> None:
        about_repair = kind not in ("world", "sensor", "escalated", "replayed")
        label = self.current.label if self.current and about_repair else None
        self.trace.ledger.add(kind, text, {"k": k, **data}, label)

    def broken(self, k: int) -> bool:
        return self.s.start <= k and (self.s.revert_at is None or k < self.s.revert_at)

    def arrivals(self, k: int) -> tuple[dict[object, Row], list[Row]]:
        return arriving(self.s.fault if self.broken(k) else None, self.s.seed, k, self.p.n)

    def usable(self, plan: Plan, k: int, only: Iterable[int] | None = None) -> list[Repaired]:
        """Rows of batch k that the repair can handle and that then meet the contract."""
        truth, rows = self.arrivals(k)
        positions = range(len(rows)) if only is None else sorted(only)
        repaired = apply_each(plan, [rows[i] for i in positions], self.ids)
        allowed = allowed_columns(plan)
        out, seen = [], set()
        for i, row in zip(positions, repaired, strict=True):
            if row is None:
                continue
            name = row.get("event_id")
            source = truth.get(name)
            same = source is not None and same_row(row, source)
            # source rows meet the contract, so a row equal to one can only have extra columns
            if (not same or len(row) > len(CONTRACT.columns)) and CONTRACT.violations(row, allowed):
                continue
            again = name in seen or name in self.ids
            seen.add(name)
            out.append(Repaired((k, i), row, again or not same))
        return out

    def put_out(self, rows: Iterable[Repaired]) -> int:
        """Release rows into the table. Returns how many of them are wrong."""
        t, wrong = self.trace, 0
        for r in rows:
            t.quarantined.discard(r.key)
            t.released.add(r.key)
            name = r.row["event_id"]
            self.versions[r.key] = self.next, name
            self.ids[name] = self.ids.get(name, 0) + 1
            if r.wrong:
                wrong += 1
                t.wrong_keys.add(r.key)
        return wrong

    def recall(self) -> int:
        """Take the rows of the current repair back out. They still count as released."""
        t = self.trace
        keys = [key for key, (version, _) in self.versions.items() if version == self.next]
        for key in keys:
            _, name = self.versions.pop(key)
            self.ids[name] -= 1
            if not self.ids[name]:
                del self.ids[name]
        t.released.difference_update(keys)
        t.recalled.update(keys)
        t.totals.recalled += len(keys)
        return len(keys)

    # --- one batch -----------------------------------------------------------------

    def play(self) -> Trace:
        fault = every_fault(self.s.fault)
        k = -1
        while (k := k + 1) < self.batches:
            if k == self.s.start:
                what = (
                    "The world changes" if fault.truth_changes else "The producer breaks the data"
                )
                self.log(k, "world", f"{what}. {fault.story}")
            if k == self.s.revert_at:
                self.log(k, "world", self.change_text())
            self.results_arrive(k)
            if k == self.answer_at:
                self.decide(k)
            if self.state == "trial" and k == self.batches - 1:
                self.time_is_up(k)
            if self.state == "healthy" and self.current is None:
                findings = inspect(self.arrivals(k)[1], k, healthy_profile(self.p.n))
                if findings:
                    self.incident(k, findings)
            idle = self.state == "escalated" and not fault.adds_rows
            rows_in = self.p.n if idle else len(self.arrivals(k)[1])  # held unread
            self.trace.rows_in += rows_in
            self.trace.steps.append(self.release(k, rows_in))
        self.trace.totals.released = len(self.trace.released)
        return self.trace

    def change_text(self) -> str:
        if self.state in ("trial", "asking"):
            return (
                "The producer quietly goes back to normal in the middle of the trial. The limit "
                "assumes that the data stays as it is, so the harm budget doesn't cover this."
            )
        return (
            "The producer quietly goes back to normal. No repair is on trial any more, so "
            "the harm budget doesn't cover this. Only the audit watch can notice."
        )

    def results_arrive(self, k: int) -> None:
        version, rows = self.audits.pop(k - self.p.d, (0, []))
        if not rows or version != self.next:
            return  # these audits were about another repair, or about the time before it
        wrong = sum(r.wrong for r in rows)
        bad = {r.key for r in rows if r.wrong}
        self.trace.known_wrong |= bad & self.trace.quarantined
        if self.state in ("escalated", "asking"):
            return
        if self.state != "trial":
            if self.watch.add(len(rows), wrong):
                self.alarm(k)
            return
        self.checked = [self.looked_up(r) for r in rows] + self.checked
        outcome = self.policy.arrive(self.policy.candidate, len(rows), wrong)
        if outcome == "promote":
            self.promote(k)
        elif outcome:
            back = self.recall()
            self.log(
                k,
                "rejected",
                f"Rejected: the audits show too many wrong rows. {back:,} rows are taken back out.",
                taken_back=back,
            )
            self.give_up_on_current("Rejected by the audits")
            if (
                self.s.learn
                and self.investigator
                and self.answer_at is None
                and outcome == "reject"
            ):
                self.learn(k)
            self.next_trial(k)

    def looked_up(self, r: Repaired) -> CheckedRow:
        """What an audit learns about a row."""
        truth, rows = self.arrivals(r.key[0])
        source = truth.get(r.row["event_id"], {})
        return CheckedRow(rows[r.key[1]], r.row, source, r.wrong and same_row(r.row, source))

    def give_up_on_current(self, outcome: str) -> None:
        assert self.current is not None
        rows, plan = self.checked, self.current.plan
        wrong = sum(not r.right for r in rows)
        self.tried.append(
            Tried(plan, self.current.label, self.current.reason, outcome, len(rows), wrong)
        )
        self.failed.append(Failed(plan, tuple(rows)))
        self.checked = []
        for case in self.trace.cases.recall(self.findings):
            if case.plan == plan:
                self.trace.cases = self.trace.cases.blame(case.number)

    def learn(self, k: int) -> None:
        """The agent looks again, with up to 30 rows that the audits have checked anyway."""
        self.proposals = self.proposals[: self.next] + self.investigate(k)

    def time_is_up(self, k: int) -> None:
        back = self.recall()
        self.log(
            k,
            "rejected",
            f"Time is up and the audits have not settled it. {back:,} rows are taken back out.",
            taken_back=back,
        )
        self.give_up_on_current("Time ran out")
        self.escalate(k)

    def alarm(self, k: int) -> None:
        if self.current is None:
            self.incident(k, [Finding("audits", "any", "audited rows are wrong too often", 0.1)])
            return
        back = self.recall()
        self.log(
            k,
            "alarm",
            f"The audit watch fires: released rows are wrong. {back:,} rows are taken back out.",
            taken_back=back,
        )
        self.give_up_on_current("Accepted, and then released rows turned out wrong")
        self.escalate(k)

    def incident(self, k: int, findings: list[Finding]) -> None:
        self.findings = findings
        self.detected_at = k
        self.state = "asking"
        text = "; ".join(f.message for f in findings[:3])
        self.log(k, "sensor", f"The sensors stop the stream: {text}.")
        self.proposals = self.ask(k, findings)
        self.next_trial(k)

    def ask(self, k: int, findings: list[Finding]) -> list[Proposal]:
        if self.s.proposer == "dial":
            return DialProposer(self.s.error, self.s.seed).propose(every_fault(self.s.fault))
        if self.investigator:
            return self.investigate(k)
        rows = self.arrivals(k)[1]
        evidence = bundle(findings, rows, k, healthy_profile(self.p.n))
        if self.s.proposer == "rules":
            return RuleProposer().propose(evidence)
        proposals = RecordedProposer(self.recordings, self.s.recording).propose(evidence)
        if not proposals:
            text = "The answer holds no valid proposal."
            self.trace.ledger.add("refused", text, {"k": k}, RECORDED)
        return proposals

    def investigate(self, k: int) -> list[Proposal]:
        assert self.investigator is not None
        desk = Desk(
            self.arrivals(k)[1],
            k,
            healthy_profile(self.p.n),
            self.findings,
            every_fault(self.s.fault).notes,
            self.s.cases,
            frozenset(self.ids),
        )
        failed = [Failed(f.plan, f.rows[:FEEDBACK_ROWS]) for f in self.failed]
        found = self.investigator.investigate(desk, failed)
        self.trace.investigations.append(found)
        verdict = found.verdict
        text = {
            "repair": f"found {_many(len(verdict.proposals), 'possible repair')}",
            "data_is_right": "says that the data is right",
            "hand_over": f"hands over. {verdict.why}",
        }[verdict.kind]
        text = f"The agent looks into it ({_many(found.tested, 'test')}) and {text}".rstrip(".")
        self.trace.ledger.add("investigated", f"{text}.", {"k": k}, self.investigator.label)
        return list(verdict.proposals)

    def next_trial(self, k: int) -> None:
        """Take the next proposal that survives a check on a copy, or call a person."""
        rows = self.arrivals(k)[1]
        while self.policy.state != "escalated" and self.next < len(self.proposals):
            self.current = proposal = self.proposals[self.next]
            self.next += 1
            number = f"Proposal {self.next} of {len(self.proposals)}"
            if proposal.label == PERSON:
                number = "The person's repair"
            self.log(
                k,
                "proposal",
                f"{number}: {describe(proposal.plan)}.",
                plan=plan_to_json(proposal.plan),
                reason=proposal.reason,
            )
            copy = self.usable(proposal.plan, k)
            share = len(copy) / len(rows)
            if share < USABLE:
                self.log(
                    k,
                    "refused",
                    f"Refused before any test: only {100 * share:.0f}% of rows come out usable.",
                    usable=round(share, 4),
                )
                outcome = f"Refused on a copy, only {100 * share:.0f}% of rows usable"
                self.tried.append(Tried(proposal.plan, proposal.label, proposal.reason, outcome))
                continue
            changed = next((r for r in copy if r.row != rows[r.key[1]]), copy[0])
            example = {"before": rows[changed.key[1]], "after": changed.row}
            self.widest = 0
            self.trace.known_wrong.clear()
            if self.policy.state == "promoted":
                self.log(k, "applied", "Applied to every row at once, without a test.", **example)
                self.full(k)
            else:
                self.state = "trial"
                self.log(k, "trial", "The test starts. Sampled rows are audited.", **example)
            return
        self.escalate(k)

    def promote(self, k: int) -> None:
        self.log(k, "promoted", "Promoted: the audits show at most 1% wrong. All rows flow.")
        assert self.current is not None
        by_person = self.current.label == PERSON
        self.trace.cases = self.trace.cases.learn(
            self.findings, self.current.plan, "trial of a person's repair" if by_person else "trial"
        )
        self.full(k)

    def full(self, k: int) -> None:
        assert self.current is not None and self.detected_at is not None
        self.trace.totals.batches_to_full = k - self.detected_at
        self.trace.in_use = self.current.plan
        waiting: dict[int, list[int]] = {}
        for batch, i in self.trace.quarantined - self.trace.known_wrong:
            waiting.setdefault(batch, []).append(i)
        for batch in sorted(waiting):
            self.backlog += self.usable(self.current.plan, batch, waiting[batch])
        self.state = "promoted"

    def escalate(self, k: int) -> None:
        self.state = "escalated"
        self.backlog = []
        self.log(k, "escalated", "Waiting for a person. Every row is held until then.")
        self.trace.handoff = self.write_handoff(k)
        if self.s.decision and self.answer_at is None:
            self.answer_at = k + self.s.decision.after
            self.batches = min(self.answer_at + AFTER_DECISION, MOST_BATCHES)

    def write_handoff(self, k: int) -> Handoff:
        t = self.trace
        held = len(t.quarantined) + len(self.arrivals(k)[1])  # with those of this batch
        back = len(t.recalled)
        checked = [r for f in self.failed for r in f.rows]
        suggestion = self.suggest(k, checked)
        since = self.detected_at if self.detected_at is not None else k
        impact = {
            "since_batch": since,
            "rows_waiting": held + back,
            "rows_taken_back": back,
            "rows_checked": len(checked),
        }
        failed = (
            f"{_many(len(self.tried), 'repair')} failed" if self.tried else "No repair was tried"
        )
        return Handoff(
            f"The sensors stopped the stream in batch {since}. "
            f"{failed}, and {held + back:,} rows are waiting.",
            impact,
            tuple(f.message for f in self.findings),
            tuple(self.tried),
            ruled_out(t.investigations),
            open_question(t.investigations, self.tried),
            suggestion,
            RULES if suggestion is not None else None,
            tuple((e.data["k"], e.text) for e in t.ledger.entries if e.kind != "world"),
            tuple(r for r in checked if not r.right)[:EXAMPLES],
        )

    def suggest(self, k: int, checked: list[CheckedRow]) -> Plan | None:
        """The shortest repair that fits every row checked so far, if it is new and usable."""
        plan = fit_rows(checked[:FITTED_ROWS])
        if plan is None or plan in [t.plan for t in self.tried]:
            return None
        rows = self.arrivals(k)[1]
        return plan if len(self.usable(plan, k)) >= USABLE * len(rows) else None

    def decide(self, k: int) -> None:
        decision, handoff = self.s.decision, self.trace.handoff
        assert decision is not None and handoff is not None
        plan = handoff.suggestion if decision.kind == "approve" else decision.plan
        text = {
            "approve": "A person approves the suggested repair.",
            "change": "A person writes a repair.",
            "reject": "A person rejects. Every row stays held until the producer fixes the source.",
        }[decision.kind]
        if plan is not None:
            text += f" It gets a second budget of {self.p.b} wrong rows, signed for by a person."
        elif decision.kind == "approve":
            text = "A person approves, but there is no suggestion. Every row stays held."
        self.trace.ledger.add(
            "decision", text, {"k": k, "choice": decision.kind, "reason": decision.reason}, PERSON
        )
        if plan is None:
            return
        self.policy = POLICIES[self.s.policy](self.p)
        self.watch = AuditWatch(self.p)
        self.trace.wrong_in_budget.append(0)
        self.proposals = [*self.proposals[: self.next], Proposal(plan, "", PERSON)]
        self.state = "asking"
        self.next_trial(k)

    def release(self, k: int, rows_in: int) -> Step:
        t = self.trace.totals
        replayed = wrong = out = 0
        trial = self.state == "trial"
        plan = self.current.plan if self.current else ()
        self.trace.quarantined.update((k, i) for i in range(rows_in))

        if self.state != "escalated":
            if self.current is None:  # healthy, so nothing to repair and nothing to check
                rows = self.unchecked(k)
                chosen = rows
            else:
                rows = self.usable(plan, k)
                count = self.policy.release(len(rows))
                chosen = rows if count == len(rows) else self.draw("release", k, rows, count)
            self.audits[k] = (self.next, self.draw("audit", k, rows, self.p.m))
            out = len(chosen)
            wrong = self.put_out(chosen)
            if trial:
                t.wrong_in_trial += wrong
                self.trace.wrong_in_budget[-1] += wrong
                self.log_widening(k, out)
            elif self.current is None:
                t.leaked_before_detection += wrong
            else:
                t.wrong_after += wrong
        if self.backlog or self.replay.backlog:
            replayed, late_wrong = self.replay_some(k)
            wrong += late_wrong
            t.wrong_after += late_wrong
        elif self.state == "promoted":
            self.state = "healthy"

        t.held += rows_in - out
        room = getattr(self.policy, "room", None) if trial else None
        upper = getattr(self.policy, "upper", None) if trial else None
        return Step(
            k,
            self.state,
            self.next - 1 if self.current else None,
            out,
            rows_in - out,
            replayed,
            wrong,
            room,
            upper,
            len(self.backlog),
        )

    def unchecked(self, k: int) -> list[Repaired]:
        truth, rows = self.arrivals(k)
        out, seen = [], set()
        for i, row in enumerate(rows):
            name = row.get("event_id")
            wrong = name in seen or name not in truth or not same_row(row, truth[name])
            seen.add(name)
            out.append(Repaired((k, i), row, wrong))
        return out

    def draw(self, purpose: str, k: int, rows: list[Repaired], count: int) -> list[Repaired]:
        """A random sample. Audits don't depend on the policy, so all face the same ones."""
        who = f"/{self.policy.name}" if purpose == "release" else ""
        return Random(f"{self.s.seed}/{purpose}/{k}{who}").sample(rows, min(count, len(rows)))

    def log_widening(self, k: int, out: int) -> None:
        if out == 0 or out < 2 * self.widest:
            return
        self.widest = out
        self.log(k, "widened", f"{out:,} rows of this batch go out, the rest stay held.", rows=out)

    def replay_some(self, k: int) -> tuple[int, int]:
        fresh = 0
        if self.state == "promoted":
            self.state = "replaying"
            fresh = len(self.backlog)
            self.log(k, "replaying", f"{fresh:,} held rows go through the repair, a few at a time.")
        count = self.replay.step(fresh)
        batch, self.backlog = self.backlog[:count], self.backlog[count:]
        batch = [r for r in batch if r.key not in self.trace.known_wrong]
        wrong = self.put_out(batch)
        if not self.backlog:
            self.state = "healthy"
            self.log(k, "replayed", "The backlog is empty. The pipeline is healthy again.")
        return len(batch), wrong
