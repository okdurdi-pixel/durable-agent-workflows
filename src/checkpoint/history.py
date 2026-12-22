"""Append-only, hash-chained event history.

The history is the source of truth for a workflow execution. Every
decision the engine makes (activity result, timer firing, signal,
version marker) is recorded as an event; recovery replays the
workflow code against this history instead of re-executing effects.

Events form a SHA-256 hash chain: each event commits to the hash of
its predecessor, so tampering with or truncating recorded history is
detectable on restore -- important when history decides whether a
payment or an email already happened.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field


def canonical(obj) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), default=str)


def payload_hash(obj) -> str:
    return hashlib.sha256(canonical(obj).encode()).hexdigest()


@dataclass
class Event:
    seq: int
    kind: str
    data: dict
    at_ms: int
    prev_hash: str
    hash: str = ""

    def compute_hash(self) -> str:
        body = canonical({"seq": self.seq, "kind": self.kind, "data": self.data,
                          "at_ms": self.at_ms, "prev_hash": self.prev_hash})
        return hashlib.sha256(body.encode()).hexdigest()


@dataclass
class EventStore:
    workflow_id: str
    events: list[Event] = field(default_factory=list)

    def append(self, kind: str, data: dict, at_ms: int) -> Event:
        prev = self.events[-1].hash if self.events else "GENESIS"
        ev = Event(seq=len(self.events), kind=kind, data=data,
                   at_ms=at_ms, prev_hash=prev)
        ev.hash = ev.compute_hash()
        self.events.append(ev)
        return ev

    def verify_chain(self) -> bool:
        prev = "GENESIS"
        for i, ev in enumerate(self.events):
            if ev.seq != i or ev.prev_hash != prev or ev.hash != ev.compute_hash():
                return False
            prev = ev.hash
        return True

    def kinds(self) -> list[str]:
        return [e.kind for e in self.events]

    def snapshot(self) -> dict:
        """Checkpoint: enough to restore and to detect divergence."""
        return {
            "workflow_id": self.workflow_id,
            "history_len": len(self.events),
            "last_hash": self.events[-1].hash if self.events else "GENESIS",
            "events": [asdict(e) for e in self.events],
        }

    @classmethod
    def restore(cls, snap: dict) -> "EventStore":
        store = cls(snap["workflow_id"],
                    [Event(**e) for e in snap["events"]])
        if len(store.events) != snap["history_len"]:
            raise ValueError("snapshot history length mismatch")
        if store.events and store.events[-1].hash != snap["last_hash"]:
            raise ValueError("snapshot last_hash mismatch")
        if not store.verify_chain():
            raise ValueError("event history hash chain is broken (tampered?)")
        return store

    def to_json(self) -> str:
        return json.dumps(self.snapshot())

    @classmethod
    def from_json(cls, text: str) -> "EventStore":
        return cls.restore(json.loads(text))
