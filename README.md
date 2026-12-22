# Checkpoint

Durable execution for agents: event-sourced history, deterministic replay, and exactly-once tool effects.

![Python](https://img.shields.io/badge/python-3.11%2B-3776AB)
![Tests](https://img.shields.io/badge/tests-unittest-2ea44f)
![Dependencies](https://img.shields.io/badge/dependencies-stdlib%20only-lightgrey)
![License](https://img.shields.io/badge/license-MIT-blue)

## Why this exists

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

## Features

| Capability | What it does | Where |
|---|---|---|
| Event-sourced history | Append-only events, SHA-256 hash chain, tamper detection on restore | `history.py` |
| Deterministic replay | Recovery re-runs workflow code against recorded outcomes | `engine.py` |
| Exactly-once effects | Idempotency-key ledger; same key + different payload is a loud conflict | `ledger.py` |
| Activity retries | Exponential backoff with bounded jitter, seeded deterministically | `engine.py` |
| Timers | Logical clock; a 60 s hold costs no wall time in tests | `engine.py` |
| Signals | Human-in-the-loop waits; workflow parks until signalled | `engine.py` |
| Versioning | GetVersion markers; old histories take the old branch | `engine.py` |
| Checkpoint/restore | JSON snapshot of history + ledger with integrity checks | `history.py` |
| Crash injection | Crash after N events or in the effect/recording window, for tests | `engine.py` |

## Architecture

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

### Request flow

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

## Quickstart

No installs, no API keys. Python 3.11+ standard library only.

```bash
python3 demo.py                                  # end-to-end demo
python3 -m unittest discover -s tests -v         # full test suite
python3 benchmarks/bench.py                      # local benchmarks
```

Open `web/index.html` in a browser for the interactive product demo
(self-contained, no build step).

## Demo output

Captured from an actual run of `python3 demo.py` in this repository:

```text
Checkpoint demo - durable booking workflow (mock activities, local)
------------------------------------------------------------------------
    [mock activity executed] reserve_flight args={'route': 'PNQ-BLR'}
run 1: status=waiting waiting_on=approved (history: 3 events)
human approves; injecting crash after the charge effect,
before the workflow can record it...
    [mock activity executed] charge_card args={'amount_inr': 4500}
run 2: CRASH - crash after effect, before recording
recovering by replaying history (no activity should re-execute
for steps already recorded; the ledger guards the charge)...
    [mock activity executed] send_confirmation args={'payment': 'PAY-91'}
run 3: status=completed result={'status': 'booked', 'flight': 'FL-204', 'payment': 'PAY-91'}
       replayed=3 events, executed=1 new activities
------------------------------------------------------------------------
event history (hash-chained, verified: True):
  #0 WorkflowStarted    at=0ms hash=dcd6397dd4...
  #1 ActivityCompleted  at=0ms hash=ed6e153887...
  #2 TimerFired         at=60000ms hash=3513e6c7d7...
  #3 SignalReceived     at=60000ms hash=2acbaa792a...
  #4 ActivityCompleted  at=60000ms hash=ac45fe8da6...
  #5 ActivityCompleted  at=60000ms hash=953c55189b...
  #6 WorkflowCompleted  at=60000ms hash=15979fd280...
activity executions: ['reserve_flight', 'charge_card', 'send_confirmation']
charge_card executions: 1 (exactly once, despite crash + replay)
ledger suppressed duplicates: 1
```

## How it works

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

## Module map

| Module | Responsibility |
|---|---|
| `src/checkpoint/history.py` | Hash-chained append-only event store, snapshot/restore |
| `src/checkpoint/ledger.py` | Exactly-once effect ledger with conflict detection |
| `src/checkpoint/engine.py` | Replay engine: commands, retries, timers, signals, versioning, crash injection |

## Design tradeoffs

| Decision | Choice | Tradeoff |
|---|---|---|
| Generator workflows vs async/await | Generators | Explicit command boundary makes replay and nondeterminism checks tractable; less familiar than async |
| Replay vs state snapshots | Replay from history | No serialised frames to version; very long histories need compaction/continue-as-new in production |
| Hash-chained history | SHA-256 chain per event | Tamper evidence; hashing cost per event (measured in benchmarks) |
| Logical clock | Timers advance logical time | Deterministic, instant tests; production needs a real timer service |
| In-memory store + JSON snapshot | No database dependency | Readable core; production swaps in durable storage behind the same interface |

## Production mapping

This repository is the readable core, not a deployed service. The
honest mapping to production is:

| Concern | This repo | Production mapping |
|---|---|---|
| History store | In-memory + JSON snapshot | Postgres/DynamoDB append-only table, partitioned by workflow ID |
| Effect ledger | In-memory dict + snapshot | Unique-constraint table; insert-or-return-existing in one transaction |
| Timers | Logical clock | Durable timer wheel / delayed queue with the same firing semantics |
| Signals | Dict passed to run() | API/queue delivery with at-least-once semantics; history dedupes |
| Workers | Single engine object | Task queues with sticky replay cache; this is the Temporal model |
| Long histories | Full replay | Continue-as-new / history compaction past a size threshold |

## Benchmarks (local)

Measured with `benchmarks/bench.py` on the development machine for
this repository. Local numbers for relative intuition only — not
production capacity claims.

```text
live execution   2000 activities     311.5 ms       6,421 activities/s
history replay   20 x 2000 events    314.2 ms     127,292 events/s
hash-chain verify 100 x 2002 events   6209.4 ms      32,241 events/s
```

## Security notes

- History is authoritative for money-moving decisions, so it is
  hash-chained and verified on restore; treat the store as
  append-only and restrict write access to the engine.
- Idempotency keys must be unguessable or scoped per workflow in
  multi-tenant deployments; here they are derived from workflow ID
  and command sequence.
- Activity arguments and signal payloads land in history verbatim.
  Do not put secrets in them; pass references and fetch secrets
  inside the activity.
- Replay executes workflow code, so workflow code is trusted code:
  review it like any deployable, and pin versions for running
  executions via GetVersion markers.

See also `THREAT_MODEL.md`.

## Testing

The suite (`tests/`) covers the core policies, edge cases, and
property-style checks (randomized inputs with invariant assertions)
using only `unittest`:

```bash
python3 -m unittest discover -s tests -v
```

CI (`.github/workflows/ci.yml`) runs Ruff, the tests on Python
3.11/3.12, and a demo smoke test on every push.

## Repository layout

```text
src/checkpoint/     core library (stdlib only)
tests/              unittest suite
demo.py             end-to-end CLI demo (labelled mocks/simulation)
benchmarks/         local micro-benchmarks
web/index.html      self-contained interactive product demo
docs/               ARCHITECTURE.md, DECISIONS.md (ADRs)
THREAT_MODEL.md     threats and mitigations
Dockerfile          python:3.12-slim, non-root, runs the demo
```

## Roadmap

- [ ] Continue-as-new for unbounded histories
- [ ] Child workflows and cancellation scopes
- [ ] Activity heartbeats with progress checkpointing
- [ ] Postgres-backed history/ledger adapters
- [ ] Determinism linter for workflow code (banned calls)

## Interview Q&A

**Q: Why replay code instead of snapshotting state?**

Snapshotted frames couple persisted state to a code version and runtime layout. Replay treats code + history as the state, so recovery is just re-execution with recorded answers, and code changes are handled explicitly with version markers.

**Q: Where exactly can a double-charge happen, and what prevents it?**

Between the tool effect and recording its outcome. Replay will ask for the activity again; the idempotency ledger returns the cached result for the same key and payload instead of re-running the tool. The demo injects a crash in exactly that window.

**Q: What must workflow code never do?**

Read wall clocks, unseeded randomness, environment, or the network directly. Anything nondeterministic belongs in an activity (recorded) or the deterministic context helpers; otherwise replay diverges, which the engine detects and raises on.

**Q: How do you deploy a workflow change safely?**

Gate new behaviour behind GetVersion. Running executions keep the branch recorded in their history; new executions record the new version. Removing a version branch is safe only once no live history can reach it.

**Q: How does this map to Temporal?**

Same core model: event history, deterministic replay, activities with retry policies, timers, signals, and versioning (patched in Temporal). Checkpoint is a readable miniature of that model, not a replacement for the production system.

## License

MIT — see `LICENSE`. Built by Om Durdi.
