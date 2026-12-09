"""Compare BoundedFIFO and the view-state stamp with an independent oracle."""

from __future__ import annotations

import threading
import time
import unittest
from types import SimpleNamespace

import numpy as np

from src.buffers import BoundedFIFO
from src.metrics import Counters, LatencyMeter
from src.protocol import PacketType
from src.viewstate import ViewState
from tests.measurement_oracle.oracle import predict


class _Item:
    def __init__(self, seq: int, ts: int) -> None:
        self.seq = seq
        self.ts = ts


def _run(policy: str, capacity: int, items, *, now: int, growth: int = 50):
    clock = {"now": now}
    fifo = BoundedFIFO(
        capacity,
        overflow_policy=policy,
        age_fn=lambda item: clock["now"] - item.ts,
        block_budget=0.0,
        unbounded_growth=growth,
    )
    for seq, ts in items:
        fifo.push(_Item(seq, ts))
    stats = fifo.stats()
    kept = [(item.seq, item.ts) for item in fifo.drain()]
    return kept, stats


class OracleContractTests(unittest.TestCase):
    def _check(self, policy: str, capacity: int, items, *, now: int = 10_000, growth: int = 50):
        expected = predict(policy, capacity, items, now=now, growth=growth)
        kept, stats = _run(policy, capacity, items, now=now, growth=growth)
        self.assertEqual([seq for seq, _ts in kept], expected.occupancy)
        self.assertEqual(stats["dropped"], len(expected.dropped))
        self.assertEqual(stats["dropped_hard_cap"], len(expected.dropped_hard_cap))
        self.assertEqual(stats["dropped_block_timeout"], len(expected.dropped_block))
        self.assertEqual(stats["pushed"], len(items))
        self.assertEqual(stats["occupancy"], len(kept))
        self.assertEqual(stats["max_occupancy"], expected.max_occupancy)
        self.assertEqual(stats["pushed"], len(kept) + stats["dropped"])
        ages = stats["dropped_age_ms"]
        if expected.discard_age:
            self.assertEqual(ages["count"], len(expected.discard_age))
            self.assertEqual(ages["max_ms"], float(max(age for _seq, age in expected.discard_age)))
        else:
            self.assertEqual(ages["count"], 0)

    def test_drop_oldest_evicts_the_head(self):
        items = [(1, 1000), (2, 2000), (3, 3000), (4, 4000)]
        self._check("drop_oldest", 2, items)
        expected = predict("drop_oldest", 2, items, now=10_000)
        self.assertEqual(expected.dropped, [1, 2])
        self.assertEqual(expected.discard_age, [(1, 9000), (2, 8000)])

    def test_drop_newest_refuses_the_arrival(self):
        items = [(1, 1000), (2, 2000), (3, 3000)]
        self._check("drop_newest", 2, items)
        expected = predict("drop_newest", 2, items, now=10_000)
        self.assertEqual(expected.dropped, [3])
        self.assertEqual(expected.discard_age, [(3, 7000)])

    def test_block_timeout_drops_the_arrival(self):
        items = [(1, 1000), (2, 2000), (3, 5000)]
        self._check("block", 2, items)
        expected = predict("block", 2, items, now=10_000)
        self.assertEqual(expected.dropped_block, [3])

    def test_capped_growth_hard_cap_drops_the_oldest(self):
        items = [(i, i * 100) for i in range(1, 6)]
        self._check("unbounded", 2, items, growth=2)
        expected = predict("unbounded", 2, items, now=10_000, growth=2)
        self.assertEqual(expected.dropped_hard_cap, [1])
        self.assertEqual(expected.occupancy, [2, 3, 4, 5])

    def test_post_fold_staleness_uses_the_fold_clock(self):
        import src.viewstate as viewstate

        fold_at = 50_000
        original = viewstate.now_ms
        viewstate.now_ms = lambda: fold_at
        try:
            state = ViewState(history=4, n_bins=4, n_channels=1, waveform_len=4)
            staleness = LatencyMeter()
            latency = LatencyMeter()
            counters = Counters()
            packets = [
                SimpleNamespace(
                    type=PacketType.WAVEFORM,
                    channel=0,
                    timestamp_ms=40_000,
                    values=np.zeros(4, dtype=np.float32),
                ),
                SimpleNamespace(
                    type=PacketType.WAVEFORM,
                    channel=0,
                    timestamp_ms=47_500,
                    values=np.ones(4, dtype=np.float32),
                ),
            ]
            state.ingest(packets, latency, counters, staleness)
        finally:
            viewstate.now_ms = original
        snap = staleness.snapshot()
        self.assertEqual(snap["count"], 1)
        self.assertEqual(snap["p50_ms"], 50_000 - 47_500)
        ages = latency.snapshot()
        self.assertEqual(ages["count"], 2)
        self.assertEqual(ages["max_ms"], 50_000 - 40_000)

    def test_block_with_a_positive_budget_waits_for_the_consumer(self):
        fifo = BoundedFIFO(capacity=1, overflow_policy="block", block_budget=1.0)
        fifo.push(_Item(1, 1000))
        released = threading.Event()

        def producer():
            fifo.push(_Item(2, 2000))
            released.set()

        thread = threading.Thread(target=producer, daemon=True)
        thread.start()
        time.sleep(0.05)
        self.assertTrue(thread.is_alive())
        self.assertEqual([item.seq for item in fifo.drain()], [1])
        thread.join(timeout=1.0)
        self.assertTrue(released.is_set())
        self.assertEqual([item.seq for item in fifo.drain()], [2])
        self.assertEqual(fifo.stats()["dropped"], 0)

    def test_block_with_a_positive_budget_drops_after_the_timeout(self):
        fifo = BoundedFIFO(capacity=1, overflow_policy="block", block_budget=0.1)
        fifo.push(_Item(1, 1000))
        started = time.perf_counter()
        accepted = fifo.push(_Item(2, 2000))
        waited = time.perf_counter() - started
        self.assertGreaterEqual(waited, 0.09)
        self.assertLess(waited, 0.6)
        self.assertTrue(accepted)
        stats = fifo.stats()
        self.assertEqual(stats["dropped"], 1)
        self.assertEqual(stats["dropped_block_timeout"], 1)
        self.assertEqual([item.seq for item in fifo.drain()], [1])


if __name__ == "__main__":
    unittest.main()
