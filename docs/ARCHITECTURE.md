# Architecture — Checkpoint

Durable execution for agents: event-sourced history, deterministic replay, and exactly-once tool effects.

## Context

Agent workflows run for minutes to days, call tools with real side
effects (payments, emails, bookings), wait on humans, and crash.
The naive implementation — a function with try/except and a database
row for status — fails in the worst possible window: the card was
charged, the process died before recording it, and the retry charges
again.

Checkpoint implements the durable-execution core that solves this:
workflow code is a generator that yields commands; every outcome is
recorded in a hash-chained event history; recovery replays the same
code against history instead of re-executing effects; and an
idempotency ledger makes each tool effect happen exactly once even
when the crash lands between the effect and its record. Timers,
signals, retry policies, and code versioning are first-class, because
real agent workflows need all four.

## Component diagram

```mermaid
flowchart LR
    WF[Workflow generator] -->|yields commands| ENG[Engine]
    ENG -->|answers from| HIST[(Event history<br/>hash-chained)]
    ENG -->|live execution| ACT[Activities / tools]
    ACT --> LEDGER[(Effect ledger<br/>idempotency keys)]
    ENG --> TIMER[Logical timers]
    SIG[Signals] --> ENG
    HIST --> SNAP[Snapshot / restore]
```

## Sequence

```mermaid
sequenceDiagram
    participant W as Workflow code
    participant E as Engine
    participant H as History
    participant L as Ledger
    participant T as Tool
    W->>E: yield Activity(charge_card)
    E->>L: execute(key, payload)
    L->>T: charge (once)
    T-->>L: result, cached
    Note over E: crash before recording
    W->>E: replay: yield Activity(charge_card)
    E->>L: execute(same key, same payload)
    L-->>E: cached result, tool not re-run
    E->>H: ActivityCompleted
    E-->>W: result
```

## Modules

| Module | Responsibility |
|---|---|
| `src/checkpoint/history.py` | Hash-chained append-only event store, snapshot/restore |
| `src/checkpoint/ledger.py` | Exactly-once effect ledger with conflict detection |
| `src/checkpoint/engine.py` | Replay engine: commands, retries, timers, signals, versioning, crash injection |

## Data flow and invariants

### Workflows as generators

A workflow is a Python generator that yields commands (`Activity`,
`Timer`, `WaitSignal`, `GetVersion`) and receives their results.
The engine drives it. This shape is deliberate: the workflow's local
variables and control flow are the state, and replay reconstructs
them by re-running the code, so there is no serialised stack frame
to version or corrupt.

### Replay, and the determinism contract

On first execution the engine runs activities and records outcomes.
After a crash it re-runs the same code from the top, answering each
command from history until history runs out, then goes live. For
that to be sound, workflow code must be deterministic: no wall
clocks, no unseeded randomness, no direct I/O. The context provides
`ctx.now_ms()`, `ctx.random()`, and `ctx.uuid()`, all deterministic
across replay. If changed code yields a command that does not match
the next recorded event, the engine raises `NonDeterminismError`
instead of silently diverging — divergence is how double-charges
happen.

### Exactly-once effects

Replay alone is not enough, because of the danger window: the tool
effect happened, the process crashed before the outcome reached
history, and replay quite reasonably asks for the activity again.
The effect ledger closes that window. Every activity executes
through the ledger under an idempotency key (default:
workflow + command sequence + name) with a payload hash. Same key
and payload returns the cached result without re-running the tool;
same key with a different payload raises a conflict, because that is
a bug that must surface, not a retry.

### Retries, timers, signals

Activities retry with exponential backoff and bounded jitter; the
jitter RNG is seeded per command so retry schedules are reproducible
in tests. Exhausted retries throw `ActivityError` into the workflow
generator, so compensation logic (release the flight hold) is
ordinary code. Timers advance a logical clock — a workflow can wait
60 seconds or 60 days with identical test cost — and signals park
the workflow in a `waiting` state until a human or another system
answers, with the signal payload recorded in history.

### Versioning running workflows

Deploying new workflow code while old executions are mid-flight is
where durable systems earn their keep. `GetVersion(change_id, max)`
records a marker on first live execution; replay returns the
recorded version, and histories that predate the change (no marker
at that point) take the default branch. New behaviour is therefore
opt-in per execution, never retroactively applied to a workflow
that started under old rules.

### History integrity

Events form a SHA-256 hash chain: each event commits to its
predecessor. Snapshot/restore verifies sequence, linkage, and
hashes, so truncated or tampered history — history that decides
whether a payment already happened — is detected instead of
trusted.

## Production mapping

| Concern | This repo | Production mapping |
|---|---|---|
| History store | In-memory + JSON snapshot | Postgres/DynamoDB append-only table, partitioned by workflow ID |
| Effect ledger | In-memory dict + snapshot | Unique-constraint table; insert-or-return-existing in one transaction |
| Timers | Logical clock | Durable timer wheel / delayed queue with the same firing semantics |
| Signals | Dict passed to run() | API/queue delivery with at-least-once semantics; history dedupes |
| Workers | Single engine object | Task queues with sticky replay cache; this is the Temporal model |
| Long histories | Full replay | Continue-as-new / history compaction past a size threshold |

## Failure modes

- Invalid inputs raise typed errors at the boundary rather than
  corrupting state (see the test suite for the enumerated cases).
- Mock/simulated components are labelled in code, demo output, and
  docs; nothing in the core silently pretends to be a real provider.
- The core is deterministic given the same inputs, which is what
  makes the property-style tests and reproducible demos possible.

## Non-goals

- No network server, persistence layer, or vendor SDK in the core;
  those are production mappings, documented above, not hidden stubs.
- No claim of production scale: benchmarks are local and labelled.
