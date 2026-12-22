#!/usr/bin/env python3
"""Local micro-benchmarks (this machine only; not production claims)."""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from checkpoint import Activity, Engine, EventStore  # noqa: E402


def long_workflow(ctx, inp):
    total = 0
    for i in range(inp["steps"]):
        total += yield Activity("step", {"i": i})
    return total


def main():
    engine = Engine(activities={"step": lambda a: 1})
    store = EventStore("bench")
    start = time.perf_counter()
    engine.run(long_workflow, "bench", {"steps": 2000}, store=store)
    live = time.perf_counter() - start
    print(f"live execution   2000 activities  {live * 1000:8.1f} ms  "
          f"{2000 / live:>10,.0f} activities/s")
    start = time.perf_counter()
    for _ in range(20):
        engine.run(long_workflow, "bench", store=store)
    replay = time.perf_counter() - start
    print(f"history replay   20 x 2000 events {replay * 1000:8.1f} ms  "
          f"{40_000 / replay:>10,.0f} events/s")
    start = time.perf_counter()
    for _ in range(100):
        store.verify_chain()
    verify = time.perf_counter() - start
    print(f"hash-chain verify 100 x {len(store.events)} events "
          f"{verify * 1000:8.1f} ms  {100 * len(store.events) / verify:>10,.0f} events/s")


if __name__ == "__main__":
    main()
