"""Exactly-once tool-effect ledger.

Activities are retried and workflows are replayed, so a tool call
(send email, charge card, write row) can be *attempted* many times
but must take *effect* once. The ledger keys every effect by an
idempotency key and stores the payload hash and result:

* same key + same payload  -> cached result, effect not re-run;
* same key + other payload -> conflict error (a bug, surfaced loudly);
* crash after the effect but before the workflow recorded it ->
  replay hits the ledger and gets the original result.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from .history import payload_hash


class IdempotencyConflict(Exception):
    pass


@dataclass
class EffectRecord:
    key: str
    payload_hash: str
    result: object
    executions: int = 1


@dataclass
class EffectLedger:
    records: dict[str, EffectRecord] = field(default_factory=dict)
    suppressed_duplicates: int = 0

    def execute(self, key: str, payload, fn):
        """Run fn() at most once for (key, payload); cache its result."""
        digest = payload_hash(payload)
        existing = self.records.get(key)
        if existing is not None:
            if existing.payload_hash != digest:
                raise IdempotencyConflict(
                    f"key {key!r} reused with a different payload")
            self.suppressed_duplicates += 1
            return existing.result, False
        result = fn()
        self.records[key] = EffectRecord(key, digest, result)
        return result, True

    def has(self, key: str) -> bool:
        return key in self.records

    def snapshot(self) -> dict:
        return {"records": {k: {"payload_hash": r.payload_hash,
                                 "result": r.result,
                                 "executions": r.executions}
                             for k, r in self.records.items()},
                "suppressed_duplicates": self.suppressed_duplicates}

    @classmethod
    def restore(cls, snap: dict) -> "EffectLedger":
        ledger = cls(suppressed_duplicates=snap.get("suppressed_duplicates", 0))
        for key, r in snap["records"].items():
            ledger.records[key] = EffectRecord(
                key, r["payload_hash"], r["result"], r["executions"])
        return ledger
