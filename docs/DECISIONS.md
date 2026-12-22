# Architecture decision records — Checkpoint

## ADR-1: Generator-based workflow definition

**Context.** The command boundary must be explicit for replay and nondeterminism detection.

**Decision.** Workflows yield commands; the engine owns execution, recording, and recovery.

## ADR-2: Ledger in front of every activity

**Context.** Replay cannot distinguish 'effect never happened' from 'effect happened, record lost'.

**Decision.** Idempotency keys + payload hashes make re-execution safe and key reuse with new payloads a loud error.

## ADR-3: Hash-chained history

**Context.** History decides whether side effects already happened; silent tampering or truncation is a correctness and audit failure.

**Decision.** Each event commits to its predecessor; restore verifies the full chain.

## ADR-4: Logical time

**Context.** Wall-clock timers make tests slow and replay nondeterministic.

**Decision.** Timers advance a logical clock recorded in history; production swaps in a durable timer service.
