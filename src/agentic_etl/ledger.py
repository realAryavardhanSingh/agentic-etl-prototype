"""An append-only log. Each entry carries the hash of the one before it."""

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class Entry:
    kind: str
    text: str
    data: dict[str, Any]
    label: str | None  # who made the proposal this is about
    previous: str
    hash: str


def _digest(kind: str, text: str, data: Any, label: str | None, previous: str) -> str:
    content = json.dumps([kind, text, data, label, previous], sort_keys=True)
    return hashlib.sha256(content.encode()).hexdigest()


@dataclass
class Ledger:
    entries: list[Entry] = field(default_factory=list)

    def add(self, kind: str, text: str, data: dict[str, Any], label: str | None = None) -> None:
        previous = self.entries[-1].hash if self.entries else ""
        kept = json.loads(json.dumps(data))
        digest = _digest(kind, text, kept, label, previous)
        self.entries.append(Entry(kind, text, kept, label, previous, digest))

    def verify(self) -> bool:
        previous = ""
        for e in self.entries:
            if e.previous != previous:
                return False
            if e.hash != _digest(e.kind, e.text, e.data, e.label, previous):
                return False
            previous = e.hash
        return True
