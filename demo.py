#!/usr/bin/env python3
"""Checkpoint demo: book a flight, crash mid-workflow, recover.

Activities are local labelled mocks. The crash is injected after the
card charge effect runs but before the workflow records it -- the
danger window where naive retry logic double-charges.
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "src"))

from checkpoint import (Activity, Engine, EventStore, SimulatedCrash,  # noqa: E402
                        Timer, WaitSignal)

CALLS = []


def booking(ctx, inp):
    flight = yield Activity("reserve_flight", {"route": inp["route"]})
    yield Timer(60_000)                       # hold expires in 60s (logical)
    approval = yield WaitSignal("approved")   # human-in-the-loop
    if not approval["ok"]:
        yield Activity("release_flight", {"id": flight["id"]})
        return {"status": "released"}
    payment = yield Activity("charge_card", {"amount_inr": flight["price"]})
    yield Activity("send_confirmation", {"payment": payment["id"]})
    return {"status": "booked", "flight": flight["id"], "payment": payment["id"]}


def mock(name, result):
    def fn(args):
        CALLS.append(name)
        print(f"    [mock activity executed] {name} args={args}")
        return result
    return fn


def main():
    engine = Engine(activities={
        "reserve_flight": mock("reserve_flight", {"id": "FL-204", "price": 4500}),
        "charge_card": mock("charge_card", {"id": "PAY-91"}),
        "release_flight": mock("release_flight", {"ok": True}),
        "send_confirmation": mock("send_confirmation", {"sent": True}),
    })
    store = EventStore("booking-42")
    print("Checkpoint demo - durable booking workflow (mock activities, local)")
    print("-" * 72)
    r = engine.run(booking, "booking-42", {"route": "PNQ-BLR"}, store=store)
    print(f"run 1: status={r.status} waiting_on={r.waiting_on} "
          f"(history: {len(store.events)} events)")
    print("human approves; injecting crash after the charge effect,")
    print("before the workflow can record it...")
    engine.crash_after_effect = True
    # First live effect after resume is charge_card: crash in the window.
    try:
        engine.run(booking, "booking-42", store=store,
                   signals={"approved": {"ok": True}})
    except SimulatedCrash as exc:
        print(f"run 2: CRASH - {exc}")
    engine.crash_after_effect = False
    print("recovering by replaying history (no activity should re-execute")
    print("for steps already recorded; the ledger guards the charge)...")
    r = engine.run(booking, "booking-42", store=store)
    print(f"run 3: status={r.status} result={r.result}")
    print(f"       replayed={r.replayed_events} events, "
          f"executed={r.executed_activities} new activities")
    print("-" * 72)
    print("event history (hash-chained, verified: "
          f"{store.verify_chain()}):")
    for ev in store.events:
        print(f"  #{ev.seq} {ev.kind:<18} at={ev.at_ms}ms hash={ev.hash[:10]}...")
    print(f"activity executions: {CALLS}")
    print(f"charge_card executions: {CALLS.count('charge_card')} "
          f"(exactly once, despite crash + replay)")
    print(f"ledger suppressed duplicates: {engine.ledger.suppressed_duplicates}")


if __name__ == "__main__":
    main()
