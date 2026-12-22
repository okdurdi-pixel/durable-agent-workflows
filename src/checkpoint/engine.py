"""Deterministic replay engine for durable agent workflows.

A workflow is a Python generator that yields commands and receives
their results:

    def book(ctx, inp):
        flight = yield Activity("reserve_flight", {"route": inp["route"]})
        yield Timer(60_000)
        approval = yield WaitSignal("approved")
        ...

The engine drives the generator. On first execution it runs
activities, records every outcome in the event history, and returns
results. After a crash it re-runs the *same code* from the top, but
each command is answered from history instead of being re-executed,
until history runs out and execution goes live again. That is the
core trick behind durable execution systems: code + recorded history
= resumable state, with no serialised stack frames.

Determinism contract: workflow code must not read wall clocks,
randomness, or the network directly -- it uses ctx.now_ms(),
ctx.random(), and activities. If replayed code yields a command that
does not match the next recorded event, the engine raises
NonDeterminismError rather than silently diverging.
"""
from __future__ import annotations

import hashlib
import random
from dataclasses import dataclass, field

from .history import EventStore
from .ledger import EffectLedger

DEFAULT_VERSION = -1


class NonDeterminismError(Exception):
    pass


class SimulatedCrash(Exception):
    """Raised by crash injection; in-memory engine state is discarded."""


class ActivityError(Exception):
    def __init__(self, name: str, attempts: int, cause: str):
        super().__init__(f"activity {name!r} failed after {attempts} attempts: {cause}")
        self.name, self.attempts, self.cause = name, attempts, cause


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 3
    initial_interval_ms: int = 1000
    backoff_coefficient: float = 2.0
    max_interval_ms: int = 30_000
    jitter_fraction: float = 0.2

    def delay_ms(self, attempt: int, rng: random.Random) -> int:
        """Delay before retry `attempt` (1-based retry number)."""
        base = min(self.max_interval_ms,
                   self.initial_interval_ms * self.backoff_coefficient ** (attempt - 1))
        jitter = 1.0 + self.jitter_fraction * (2 * rng.random() - 1)
        return int(base * jitter)


@dataclass(frozen=True)
class Activity:
    name: str
    args: object = None
    retry: RetryPolicy = RetryPolicy()
    idempotency_key: str | None = None  # default: workflow_id:command_seq


@dataclass(frozen=True)
class Timer:
    duration_ms: int


@dataclass(frozen=True)
class WaitSignal:
    name: str


@dataclass(frozen=True)
class GetVersion:
    change_id: str
    max_version: int


@dataclass
class WorkflowContext:
    workflow_id: str
    _now_ms: int = 0
    _rng_counter: int = 0

    def now_ms(self) -> int:
        return self._now_ms

    def random(self) -> float:
        """Deterministic across replay: seeded by workflow + counter."""
        self._rng_counter += 1
        seed = hashlib.sha256(
            f"{self.workflow_id}:{self._rng_counter}".encode()).hexdigest()
        return random.Random(int(seed[:16], 16)).random()

    def uuid(self) -> str:
        self._rng_counter += 1
        h = hashlib.sha256(
            f"uuid:{self.workflow_id}:{self._rng_counter}".encode()).hexdigest()
        return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:32]}"


@dataclass
class RunResult:
    status: str            # completed | waiting | failed
    result: object = None
    waiting_on: str | None = None
    replayed_events: int = 0
    executed_activities: int = 0


# Event kinds that answer a yielded command, in order.
_DECISION_KINDS = {"ActivityCompleted", "ActivityFailed", "TimerFired",
                   "SignalReceived", "VersionMarker"}


@dataclass
class Engine:
    activities: dict = field(default_factory=dict)   # name -> callable(args)
    ledger: EffectLedger = field(default_factory=EffectLedger)
    crash_after_new_events: int | None = None        # crash injection
    crash_after_effect: bool = False                 # crash in the danger window
    _new_events: int = 0

    # -- internals -----------------------------------------------------
    def _append(self, store: EventStore, kind: str, data: dict, at_ms: int):
        ev = store.append(kind, data, at_ms)
        self._new_events += 1
        if self.crash_after_new_events is not None and \
                self._new_events >= self.crash_after_new_events:
            raise SimulatedCrash(f"crash injected after {self._new_events} new events")
        return ev

    def _run_activity(self, store, cmd: Activity, ctx, command_seq, at_ms):
        fn = self.activities.get(cmd.name)
        if fn is None:
            raise KeyError(f"no activity registered as {cmd.name!r}")
        key = cmd.idempotency_key or f"{ctx.workflow_id}:{command_seq}:{cmd.name}"
        rng = random.Random(f"{ctx.workflow_id}:{command_seq}")
        delays, last_error = [], ""
        for attempt in range(1, cmd.retry.max_attempts + 1):
            try:
                result, executed = self.ledger.execute(
                    key, {"name": cmd.name, "args": cmd.args},
                    lambda: fn(cmd.args))
                if executed and self.crash_after_effect:
                    # The effect happened; the workflow has not recorded
                    # it yet. Recovery must not repeat the effect.
                    raise SimulatedCrash("crash after effect, before recording")
                self._append(store, "ActivityCompleted",
                             {"name": cmd.name, "result": result,
                              "attempts": attempt, "retry_delays_ms": delays,
                              "idempotency_key": key}, at_ms)
                return result, executed
            except SimulatedCrash:
                raise
            except Exception as exc:  # activity failure -> retry policy
                last_error = f"{type(exc).__name__}: {exc}"
                if attempt < cmd.retry.max_attempts:
                    delays.append(cmd.retry.delay_ms(attempt, rng))
        self._append(store, "ActivityFailed",
                     {"name": cmd.name, "attempts": cmd.retry.max_attempts,
                      "error": last_error, "retry_delays_ms": delays}, at_ms)
        raise ActivityError(cmd.name, cmd.retry.max_attempts, last_error)

    # -- main entry ----------------------------------------------------
    def run(self, workflow_fn, workflow_id: str, input_data=None,
            store: EventStore | None = None,
            signals: dict | None = None) -> RunResult:
        """Run or resume a workflow. Pass the same store (and ledger)
        after a crash to recover by replay."""
        store = store or EventStore(workflow_id)
        signals = signals or {}
        self._new_events = 0
        decisions = [e for e in store.events if e.kind in _DECISION_KINDS]
        cursor = 0
        replayed = executed = 0
        ctx = WorkflowContext(workflow_id)
        if not store.events:
            self._append(store, "WorkflowStarted",
                         {"workflow": workflow_fn.__name__, "input": input_data}, 0)
        else:
            started = store.events[0]
            input_data = started.data.get("input")
            ctx._now_ms = store.events[-1].at_ms
        gen = workflow_fn(ctx, input_data)
        send_value, throw_exc = None, None
        command_seq = 0
        while True:
            try:
                cmd = gen.throw(throw_exc) if throw_exc else gen.send(send_value)
            except StopIteration as done:
                if not any(e.kind == "WorkflowCompleted" for e in store.events):
                    self._append(store, "WorkflowCompleted",
                                 {"result": done.value}, ctx._now_ms)
                return RunResult("completed", done.value,
                                 replayed_events=replayed,
                                 executed_activities=executed)
            except ActivityError as err:
                if not any(e.kind == "WorkflowFailed" for e in store.events):
                    self._append(store, "WorkflowFailed",
                                 {"error": str(err)}, ctx._now_ms)
                return RunResult("failed", str(err), replayed_events=replayed,
                                 executed_activities=executed)
            send_value, throw_exc = None, None
            command_seq += 1
            recorded = decisions[cursor] if cursor < len(decisions) else None

            if isinstance(cmd, GetVersion):
                if recorded is not None and recorded.kind == "VersionMarker" and \
                        recorded.data["change_id"] == cmd.change_id:
                    send_value = recorded.data["version"]
                    cursor += 1
                    replayed += 1
                elif recorded is not None:
                    # History predates this change: old branch, no marker.
                    send_value = DEFAULT_VERSION
                else:
                    send_value = cmd.max_version
                    self._append(store, "VersionMarker",
                                 {"change_id": cmd.change_id,
                                  "version": cmd.max_version}, ctx._now_ms)
                continue

            if recorded is not None:
                send_value, throw_exc = self._answer_from_history(cmd, recorded, ctx)
                cursor += 1
                replayed += 1
                continue

            # Live execution: history exhausted.
            if isinstance(cmd, Activity):
                try:
                    send_value, did_execute = self._run_activity(
                        store, cmd, ctx, command_seq, ctx._now_ms)
                    executed += 1 if did_execute else 0
                except ActivityError as err:
                    throw_exc = err
            elif isinstance(cmd, Timer):
                ctx._now_ms += cmd.duration_ms
                self._append(store, "TimerFired",
                             {"duration_ms": cmd.duration_ms}, ctx._now_ms)
                send_value = ctx._now_ms
            elif isinstance(cmd, WaitSignal):
                if cmd.name in signals:
                    payload = signals.pop(cmd.name)
                    self._append(store, "SignalReceived",
                                 {"name": cmd.name, "payload": payload}, ctx._now_ms)
                    send_value = payload
                else:
                    return RunResult("waiting", waiting_on=cmd.name,
                                     replayed_events=replayed,
                                     executed_activities=executed)
            else:
                raise TypeError(f"unknown command {cmd!r}")

    @staticmethod
    def _answer_from_history(cmd, recorded, ctx):
        ctx._now_ms = max(ctx._now_ms, recorded.at_ms)
        if isinstance(cmd, Activity):
            if recorded.kind not in ("ActivityCompleted", "ActivityFailed") or \
                    recorded.data["name"] != cmd.name:
                raise NonDeterminismError(
                    f"command #{recorded.seq}: code yielded Activity({cmd.name!r}) "
                    f"but history has {recorded.kind}({recorded.data.get('name')!r})")
            if recorded.kind == "ActivityCompleted":
                return recorded.data["result"], None
            return None, ActivityError(cmd.name, recorded.data["attempts"],
                                       recorded.data["error"])
        if isinstance(cmd, Timer):
            if recorded.kind != "TimerFired":
                raise NonDeterminismError(
                    f"code yielded Timer but history has {recorded.kind}")
            return recorded.at_ms, None
        if isinstance(cmd, WaitSignal):
            if recorded.kind != "SignalReceived" or \
                    recorded.data["name"] != cmd.name:
                raise NonDeterminismError(
                    f"code waited for signal {cmd.name!r} but history has "
                    f"{recorded.kind}({recorded.data.get('name')!r})")
            return recorded.data["payload"], None
        raise NonDeterminismError(f"unexpected command {cmd!r} during replay")
