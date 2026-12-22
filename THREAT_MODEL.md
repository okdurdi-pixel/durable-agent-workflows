# Threat model — Checkpoint

Scope: the durable-execution core in this repository. In-memory
store, JSON snapshots, mock activities in the demo.

| Threat | Mitigation in this repo | Production responsibility |
|---|---|---|
| History tampering hides a payment | SHA-256 hash chain, verified on restore | Append-only storage, restricted writers, audit log |
| Idempotency-key collision across tenants | Keys derived from workflow ID + sequence | Tenant-scoped keys, unique constraints |
| Secrets persisted in history | Docs: pass references, fetch in activities | Payload encryption/redaction policy |
| Malicious workflow code | Workflows are trusted, reviewed code | Code review, signed deploys, sandboxing if multi-tenant |
| Replay divergence after deploy | NonDeterminismError + GetVersion markers | Version retention until histories drain |
| Unbounded history growth | Snapshot size is explicit | Continue-as-new, compaction, retention |
