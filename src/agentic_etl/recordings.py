"""Real answers of a language model, recorded once and replayed.

Every answer belongs to one exact bundle of evidence. For any other evidence there is no
answer, and the proposer says so instead of guessing which one might fit.
"""

import hashlib
import json
from collections.abc import Sequence
from functools import lru_cache
from pathlib import Path
from typing import Any

from agentic_etl.desk import Desk, probe_from_json
from agentic_etl.events import CONTRACT
from agentic_etl.investigation import MAX_ROUNDS, Failed, Investigation, Suspect, Test, converse
from agentic_etl.proposers import MAX_PROPOSALS, RECORDED, Proposal
from agentic_etl.repairs import BadPlan, plan_from_json, plan_to_json

FOLDER = Path(__file__).resolve().parents[2] / "recordings"
SEED = "recorded"  # the bundles were made with this seed
RUNS = 3


def to_text(data: Any) -> str:
    return json.dumps(data, indent=1) + "\n"


def sha256(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def read_answer(raw: str, bundle: dict[str, Any]) -> list[dict[str, Any]]:
    """The valid plans in an answer, at most three. Everything else is dropped."""
    text = raw.strip()
    if text.startswith("```"):
        text = text.split("\n", 1)[-1].rsplit("```", 1)[0]
    try:
        given = json.loads(text)["proposals"]
    except (ValueError, KeyError, TypeError, RecursionError):
        return []
    if not isinstance(given, list):
        return []
    columns = {*CONTRACT.columns, *bundle["current_profile"]["columns"]}
    plans = []
    for item in given[:MAX_PROPOSALS]:
        try:
            plan = plan_from_json(item["plan"], columns)
        except (BadPlan, KeyError, TypeError):
            continue
        plans.append({"plan": plan_to_json(plan), "reason": str(item.get("reason", ""))})
    return plans


class RecordedProposer:
    def __init__(self, folder: Path = FOLDER, run: int = 1) -> None:
        self.folder, self.run = folder, run

    def propose(self, bundle: dict[str, Any]) -> list[Proposal]:
        wanted = sha256(to_text(bundle))
        for path in sorted((self.folder / "answers").glob(f"*-{self.run}.json")):
            answer = json.loads(path.read_text(encoding="utf-8"))
            if answer["bundle_sha256"] == wanted:
                columns = {*CONTRACT.columns, *bundle["current_profile"]["columns"]}
                return [
                    Proposal(plan_from_json(p["plan"], columns), p["reason"], RECORDED)
                    for p in answer["plans"]
                ]
        raise ValueError("there is no recorded answer for exactly this evidence")


def save_answer(folder: Path, fault: str, run: int, raw: str, recorded_on: str) -> None:
    bundle_text = (folder / "bundles" / f"{fault}.json").read_text(encoding="utf-8")
    prompt = (folder / "prompt.md").read_text(encoding="utf-8")
    answer = {
        "bundle_sha256": sha256(bundle_text),
        "prompt_sha256": sha256(prompt),
        "recorded_on": recorded_on,
        "recorded_by": "a language model",
        "run": run,
        "raw_text": raw,
        "plans": read_answer(raw, json.loads(bundle_text)),
    }
    path = folder / "answers" / f"{fault}-{run}.json"
    path.write_text(to_text(answer), encoding="utf-8")


# --- investigations: one answer for each step -------------------------------------


@lru_cache(8)
def _steps(folder: Path) -> dict[tuple[str, str], str]:
    """Raw answers by run number and by the hash of the question."""
    out = {}
    for path in sorted(folder.glob("*/*.json")):
        answer = json.loads(path.read_text(encoding="utf-8"))
        run = path.parent.name.rsplit("-", 1)[-1]
        out[run, answer["transcript_sha256"]] = answer["raw_text"]
    return out


class RecordedInvestigator:
    """Replays a recorded investigation step by step. A step that nobody answered hands over."""

    label = RECORDED

    def __init__(self, folder: Path, run: int = 1, rounds: int = MAX_ROUNDS) -> None:
        self.folder, self.run, self.rounds = folder, run, rounds
        self.tests: tuple[Test, ...] = ()
        self.suspects: tuple[Suspect, ...] = ()
        self.step = 1  # number of the next question
        self.unanswered: str | None = None  # a question without a recorded answer

    def investigate(self, desk: Desk, failed: Sequence[Failed] = ()) -> Investigation:
        if not self.rounds and not self.tests:
            # one look means one file with all the evidence, and the notes are evidence
            probe = probe_from_json({"probe": "read_notes"})
            self.tests = (Test("p1", probe, desk.ask(probe)),)
        found = converse(
            desk, failed, self._reply, self.label, self.rounds, self.tests, self.suspects
        )
        self.tests, self.suspects = found.tests, found.suspects
        return found

    def _reply(self, transcript: dict[str, Any]) -> str | None:
        text = to_text(transcript)
        raw = _steps(self.folder).get((str(self.run), sha256(text)))
        if raw is None:
            self.unanswered = text
        else:
            self.step += 1
        return raw


def save_step(
    folder: Path, prompt: str, key: str, step: int, question: str, raw: str, recorded_on: str
) -> Path:
    """Stores a raw answer next to the hash of its question. Never replaces one."""
    path = folder / key / f"{step}.json"
    if path.exists():
        raise ValueError(f"{path} is already recorded")
    answer = {
        "transcript_sha256": sha256(question),
        "prompt_sha256": sha256(prompt),
        "recorded_on": recorded_on,
        "recorded_by": "a language model",
        "run": int(key.rsplit("-", 1)[-1]),
        "raw_text": raw,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(to_text(answer), encoding="utf-8")
    _steps.cache_clear()
    return path
