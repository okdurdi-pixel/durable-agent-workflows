import os
import random
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from checkpoint import (  # noqa: E402
    DEFAULT_VERSION,
    Activity,
    ActivityError,
    EffectLedger,
    Engine,
    EventStore,
    GetVersion,
    IdempotencyConflict,
    NonDeterminismError,
    RetryPolicy,
    SimulatedCrash,
    Timer,
    WaitSignal,
)


def booking(ctx, inp):
    flight = yield Activity("reserve_flight", {"route": inp["route"]})
    yield Timer(60_000)
    approval = yield WaitSignal("approved")
    if not approval["ok"]:
        yield Activity("release_flight", {"id": flight["id"]})
        return {"status": "released"}
    payment = yield Activity("charge_card", {"amount": flight["price"]})
    return {"status": "booked", "flight": flight["id"],
            "payment": payment["id"], "at_ms": ctx.now_ms()}


def make_engine(calls):
    def reserve(args):
        calls.append("reserve")
        return {"id": "FL-1", "price": 4500}

    def charge(args):
        calls.append("charge")
        return {"id": "PAY-1"}

    def release(args):
        calls.append("release")
        return {"ok": True}

    return Engine(activities={"reserve_flight": reserve,
                              "charge_card": charge,
                              "release_flight": release})


class EngineTests(unittest.TestCase):
    def test_happy_path_waits_for_signal_then_completes(self):
        calls = []
        engine = make_engine(calls)
        store = EventStore("wf-1")
        r1 = engine.run(booking, "wf-1", {"route": "PNQ-BLR"}, store=store)
        self.assertEqual((r1.status, r1.waiting_on), ("waiting", "approved"))
        r2 = engine.run(booking, "wf-1", store=store,
                        signals={"approved": {"ok": True}})
        self.assertEqual(r2.status, "completed")
        self.assertEqual(r2.result["status"], "booked")
        self.assertEqual(calls, ["reserve", "charge"])  # replay re-ran nothing
        self.assertGreater(r2.replayed_events, 0)

    def test_rejection_path_releases(self):
        calls = []
        engine, store = make_engine(calls), EventStore("wf-2")
        engine.run(booking, "wf-2", {"route": "PNQ-BLR"}, store=store)
        r = engine.run(booking, "wf-2", store=store,
                       signals={"approved": {"ok": False}})
        self.assertEqual(r.result["status"], "released")
        self.assertEqual(calls, ["reserve", "release"])

    def test_completed_workflow_replay_is_noop(self):
        calls = []
        engine, store = make_engine(calls), EventStore("wf-3")
        engine.run(booking, "wf-3", {"route": "X"}, store=store,
                   signals={"approved": {"ok": True}})
        again = engine.run(booking, "wf-3", store=store)
        self.assertEqual(again.status, "completed")
        self.assertEqual(calls, ["reserve", "charge"])

    def test_timer_advances_logical_clock(self):
        def wf(ctx, inp):
            yield Timer(5_000)
            yield Timer(2_500)
            return ctx.now_ms()
        r = Engine().run(wf, "wf-timer")
        self.assertEqual(r.result, 7_500)

    def test_crash_recovery_replays_without_repeating_effects(self):
        calls = []
        engine = make_engine(calls)
        engine.crash_after_new_events = 2  # started + first activity
        store = EventStore("wf-crash")
        with self.assertRaises(SimulatedCrash):
            engine.run(booking, "wf-crash", {"route": "PNQ-BLR"}, store=store)
        engine.crash_after_new_events = None
        r = engine.run(booking, "wf-crash", store=store,
                       signals={"approved": {"ok": True}})
        self.assertEqual(r.status, "completed")
        self.assertEqual(calls, ["reserve", "charge"])

    def test_crash_after_effect_before_recording_is_exactly_once(self):
        calls = []
        engine = make_engine(calls)
        engine.crash_after_effect = True
        store = EventStore("wf-danger")
        with self.assertRaises(SimulatedCrash):
            engine.run(booking, "wf-danger", {"route": "PNQ-BLR"}, store=store)
        self.assertEqual(calls, ["reserve"])  # effect happened, unrecorded
        engine.crash_after_effect = False
        r = engine.run(booking, "wf-danger", store=store,
                       signals={"approved": {"ok": True}})
        self.assertEqual(r.status, "completed")
        self.assertEqual(calls.count("reserve"), 1)  # ledger suppressed replay
        self.assertGreaterEqual(engine.ledger.suppressed_duplicates, 1)

    def test_nondeterministic_code_change_detected(self):
        calls = []
        engine, store = make_engine(calls), EventStore("wf-nd")
        engine.run(booking, "wf-nd", {"route": "X"}, store=store,
                   signals={"approved": {"ok": True}})

        def changed(ctx, inp):
            yield Activity("charge_card", {"amount": 1})  # wrong first step
            return None
        with self.assertRaises(NonDeterminismError):
            engine.run(changed, "wf-nd", store=store)

    def test_deterministic_random_and_uuid_across_replay(self):
        seen = []

        def wf(ctx, inp):
            seen.append((ctx.random(), ctx.uuid()))
            yield Timer(10)
            seen.append((ctx.random(), ctx.uuid()))
            return seen[-1]
        engine, store = Engine(), EventStore("wf-rng")
        engine.run(wf, "wf-rng", store=store)
        first = list(seen)
        seen.clear()
        engine.run(wf, "wf-rng", store=store)
        self.assertEqual(seen, first)


class RetryTests(unittest.TestCase):
    def test_flaky_activity_retries_then_succeeds(self):
        attempts = {"n": 0}

        def flaky(args):
            attempts["n"] += 1
            if attempts["n"] < 3:
                raise RuntimeError("provider 503")
            return {"ok": True}

        def wf(ctx, inp):
            return (yield Activity("flaky", None,
                                   RetryPolicy(max_attempts=5,
                                               initial_interval_ms=100)))
        store = EventStore("wf-flaky")
        r = Engine(activities={"flaky": flaky}).run(wf, "wf-flaky", store=store)
        self.assertEqual(r.result, {"ok": True})
        done = [e for e in store.events if e.kind == "ActivityCompleted"][0]
        self.assertEqual(done.data["attempts"], 3)
        self.assertEqual(len(done.data["retry_delays_ms"]), 2)

    def test_exhausted_retries_throw_into_workflow(self):
        def always_fail(args):
            raise ValueError("nope")

        def wf(ctx, inp):
            try:
                yield Activity("bad", None, RetryPolicy(max_attempts=2))
            except ActivityError as err:
                return {"handled": err.attempts}
        r = Engine(activities={"bad": always_fail}).run(wf, "wf-bad")
        self.assertEqual(r.result, {"handled": 2})

    def test_backoff_grows_and_jitter_bounded(self):
        policy = RetryPolicy(initial_interval_ms=1000, backoff_coefficient=2.0,
                             max_interval_ms=5000, jitter_fraction=0.2)
        rng = random.Random(1)
        delays = [policy.delay_ms(i, rng) for i in range(1, 8)]
        self.assertTrue(all(800 <= d <= 1200 for d in delays[:1]))
        self.assertTrue(all(d <= 6000 for d in delays))
        self.assertGreater(delays[3], delays[0])


class LedgerHistoryTests(unittest.TestCase):
    def test_ledger_exactly_once_and_conflict(self):
        ledger, calls = EffectLedger(), []
        r1, ran1 = ledger.execute("k1", {"a": 1}, lambda: calls.append(1) or "x")
        r2, ran2 = ledger.execute("k1", {"a": 1}, lambda: calls.append(1) or "y")
        self.assertEqual((r1, ran1, r2, ran2), ("x", True, "x", False))
        self.assertEqual(len(calls), 1)
        with self.assertRaises(IdempotencyConflict):
            ledger.execute("k1", {"a": 2}, lambda: "z")

    def test_ledger_snapshot_roundtrip(self):
        ledger = EffectLedger()
        ledger.execute("k", {"a": 1}, lambda: {"id": 7})
        restored = EffectLedger.restore(ledger.snapshot())
        result, ran = restored.execute("k", {"a": 1}, lambda: {"id": 9})
        self.assertEqual((result, ran), ({"id": 7}, False))

    def test_hash_chain_detects_tampering(self):
        store = EventStore("wf-h")
        store.append("WorkflowStarted", {"input": 1}, 0)
        store.append("TimerFired", {"duration_ms": 5}, 5)
        self.assertTrue(store.verify_chain())
        store.events[0].data["input"] = 999
        self.assertFalse(store.verify_chain())
        with self.assertRaises(ValueError):
            EventStore.restore(store.snapshot())

    def test_snapshot_json_roundtrip_and_resume(self):
        calls = []
        engine, store = make_engine(calls), EventStore("wf-snap")
        engine.run(booking, "wf-snap", {"route": "PNQ-BLR"}, store=store)
        restored = EventStore.from_json(store.to_json())
        r = engine.run(booking, "wf-snap", store=restored,
                       signals={"approved": {"ok": True}})
        self.assertEqual(r.status, "completed")
        self.assertEqual(calls, ["reserve", "charge"])


class VersioningTests(unittest.TestCase):
    def test_new_workflow_gets_new_version_old_history_gets_default(self):
        def v2(ctx, inp):
            version = yield GetVersion("add-fraud-check", 1)
            if version >= 1:
                yield Activity("fraud_check", None)
            return version

        def v1(ctx, inp):
            yield Activity("fraud_check", None)
            return "old"

        calls = []
        engine = Engine(activities={
            "fraud_check": lambda a: calls.append(1) or {"ok": True}})
        # Fresh execution under v2 records the marker.
        fresh = EventStore("wf-v2")
        self.assertEqual(engine.run(v2, "wf-v2", store=fresh).result, 1)
        self.assertIn("VersionMarker", fresh.kinds())
        # History created by v1 (no marker) replayed under v2 code that
        # branches around the new step takes the default branch.
        old = EventStore("wf-v1")
        engine.run(v1, "wf-v1", store=old)

        def v2_compatible(ctx, inp):
            version = yield GetVersion("add-fraud-check", 1)
            yield Activity("fraud_check", None)
            if version >= 1:
                yield Activity("fraud_check", None)
            return version
        r = engine.run(v2_compatible, "wf-v1", store=old)
        self.assertEqual(r.result, DEFAULT_VERSION)

    def test_version_marker_replayed_not_redecided(self):
        def wf(ctx, inp):
            version = yield GetVersion("change-a", 3)
            yield Timer(1)
            return version
        engine, store = Engine(), EventStore("wf-vm")
        self.assertEqual(engine.run(wf, "wf-vm", store=store).result, 3)
        self.assertEqual(engine.run(wf, "wf-vm", store=store).result, 3)
        self.assertEqual(store.kinds().count("VersionMarker"), 1)


class CrashMatrixTests(unittest.TestCase):
    def test_crash_at_every_event_boundary_recovers(self):
        for crash_at in range(1, 7):
            calls = []
            engine = make_engine(calls)
            engine.crash_after_new_events = crash_at
            store = EventStore(f"wf-matrix-{crash_at}")
            try:
                engine.run(booking, store.workflow_id, {"route": "PNQ-BLR"},
                           store=store, signals={"approved": {"ok": True}})
            except SimulatedCrash:
                pass
            engine.crash_after_new_events = None
            r = engine.run(booking, store.workflow_id, store=store,
                           signals={"approved": {"ok": True}})
            self.assertEqual(r.status, "completed", f"crash_at={crash_at}")
            self.assertEqual(calls.count("reserve"), 1, f"crash_at={crash_at}")
            self.assertEqual(calls.count("charge"), 1, f"crash_at={crash_at}")
            self.assertTrue(store.verify_chain())

    def test_unknown_activity_raises(self):
        def wf(ctx, inp):
            yield Activity("missing", None)
        with self.assertRaises(KeyError):
            Engine().run(wf, "wf-missing")


if __name__ == "__main__":
    unittest.main()
