"""Real answers of a language model, recorded once and replayed.

Every answer belongs to one exact bundle of evidence. For any other evidence there is no
answer, and the proposer says so instead of guessing which one might fit.
"""

import hashlib
import json
from pathlib import Path
from typing import Any

from agentic_etl.events import CONTRACT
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
