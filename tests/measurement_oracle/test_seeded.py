"""Seeded oracle batch, mutants, a second implementation, and one pipeline case.

The 77 constructed assertions stay in ``harness.run_all_cases``. This module
counts a separate batch.
"""

from __future__ import annotations

import unittest

import numpy as np

from src.buffers import BoundedFIFO
from tests.measurement_oracle.mutants import predict_mutant
from tests.measurement_oracle.oracle import predict
from tests.measurement_oracle.oracle_alt import predict_alt

SEED = 20261209
N_SEQUENCES = 1000
POLICIES = ("drop_oldest", "drop_newest", "block", "unbounded")
MUTANTS = ("drop_newest_for_oldest", "off_by_one", "wrong_growth", "wrong_clock")


class _Item:
    def __init__(self, seq: int, ts: int) -> None:
        self.seq = seq
        self.ts = ts


def sequences(n: int = N_SEQUENCES, seed: int = SEED):
    rng = np.random.default_rng(seed)
    out = []
    for _ in range(n):
        length = int(rng.integers(1, 201))
        capacity = int(rng.integers(1, 17))
        gaps = rng.integers(1, 40, size=length)
        timestamps = np.cumsum(gaps).astype(np.int64)
        items = [(i + 1, int(timestamps[i])) for i in range(length)]
        now = int(timestamps[-1] + int(rng.integers(1, 500)))
        out.append((capacity, items, now))
    return out


def _fields(expected) -> tuple:
    return (
        tuple(expected.occupancy),
        tuple(expected.dropped),
        tuple(expected.dropped_hard_cap),
        tuple(expected.dropped_block),
        tuple(expected.discard_age),
        int(expected.max_occupancy),
    )


def _fifo_fields(policy: str, capacity: int, items, now: int):
    fifo = BoundedFIFO(
        capacity,
        overflow_policy=policy,
        age_fn=lambda item: now - item.ts,
        block_budget=0.0,
        unbounded_growth=50,
    )
    for seq, ts in items:
        fifo.push(_Item(seq, ts))
    kept = [item.seq for item in fifo.drain()]
    stats = fifo.stats()
    ages = stats["dropped_age_ms"]
    # The meter stores a summary, not each age. Compare the identities the
    # six fields name: kept ids, drop count, hard-cap count, timeout count,
    # age count and the maximum age, and maximum occupancy.
    age_count = int(ages["count"])
    age_max = None if age_count == 0 else float(ages["max_ms"])
    return kept, stats["dropped"], stats["dropped_hard_cap"], stats["dropped_block_timeout"], age_count, age_max, stats["max_occupancy"]


def compare_batch(rows) -> dict:
    """Return how many of the six fields disagree, per policy and in total."""
    mismatches = {policy: 0 for policy in POLICIES}
    comparisons = 0
    for capacity, items, now in rows:
        for policy in POLICIES:
            expected = predict(policy, capacity, items, now=now)
            kept, dropped, hard, timeout, age_count, age_max, peak = _fifo_fields(
                policy, capacity, items, now
            )
            expected_age = (
                len(expected.discard_age),
                None if not expected.discard_age else float(max(age for _seq, age in expected.discard_age)),
            )
            pairs = (
                (list(expected.occupancy), kept),
                (len(expected.dropped), dropped),
                (len(expected.dropped_hard_cap), hard),
                (len(expected.dropped_block), timeout),
                (expected_age, (age_count, age_max)),
                (expected.max_occupancy, peak),
            )
            for left, right in pairs:
                comparisons += 1
                if left != right:
                    mismatches[policy] += 1
    return {"comparisons": comparisons, "mismatches": mismatches}


def mutant_failures(rows) -> dict:
    failed = {kind: 0 for kind in MUTANTS}
    for capacity, items, now in rows:
        for policy in POLICIES:
            truth = _fields(predict(policy, capacity, items, now=now))
            for kind in MUTANTS:
                observed = _fields(predict_mutant(kind, policy, capacity, items, now=now))
                failed[kind] += sum(left != right for left, right in zip(truth, observed))
    return failed


class SeededOracleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = sequences()

    def test_six_fields_match_on_one_thousand_sequences(self):
        report = compare_batch(self.rows)
        self.assertEqual(report["comparisons"], N_SEQUENCES * len(POLICIES) * 6)
        self.assertEqual(sum(report["mismatches"].values()), 0)

    def test_second_implementation_agrees(self):
        for capacity, items, now in self.rows:
            for policy in POLICIES:
                first = predict(policy, capacity, items, now=now)
                second = predict_alt(policy, capacity, items, now=now)
                self.assertEqual(_fields(first), _fields(second))

    def test_each_mutant_fails_at_least_one_comparison(self):
        failed = mutant_failures(self.rows)
        for kind, count in failed.items():
            self.assertGreater(count, 0, kind)

    def test_block_positive_budget_keeps_the_arrival_when_the_consumer_drains(self):
        import threading

        fifo = BoundedFIFO(capacity=1, overflow_policy="block", block_budget=5.0)
        fifo.push(_Item(1, 1000))
        done = threading.Event()

        def producer():
            fifo.push(_Item(2, 2000))
            done.set()

        thread = threading.Thread(target=producer, daemon=True)
        thread.start()
        self.assertEqual([item.seq for item in fifo.drain()], [1])
        self.assertTrue(done.wait(2.0))
        thread.join(timeout=1.0)
        self.assertEqual([item.seq for item in fifo.drain()], [2])
        self.assertEqual(fifo.stats()["dropped"], 0)
        self.assertEqual(fifo.stats()["dropped_block_timeout"], 0)


WORKED = (
    ("drop_oldest", 2, [(1, 1000), (2, 2000), (3, 3000)], 10000),
    ("drop_newest", 2, [(1, 1000), (2, 2000), (3, 3000)], 10000),
    ("block", 2, [(1, 1000), (2, 2000), (3, 5000)], 10000),
    ("unbounded", 2, [(i, i * 100) for i in range(1, 6)], 10000),
    ("drop_oldest", 3, [(1, 10), (2, 20), (3, 30), (4, 40)], 100),
)


class PipelineIdentityTests(unittest.TestCase):
    def test_seeded_mix_closes_the_frame_chain(self):
        from src.protocol import PacketType
        from tests.measurement_oracle.harness import _fold, _parse_drops, _Stage

        plan = [
            (PacketType.SPECTRUM, 1),
            (PacketType.WAVEFORM, 2),
            (PacketType.AUDIO, 3),
            None,
            (PacketType.SPECTRUM, 4),
            (PacketType.SPECTRUM, 4),
            (PacketType.AUDIO, 6),
            (PacketType.WAVEFORM, 7),
        ]
        stage = _Stage("drop_oldest", 8)
        try:
            sent = 0
            # Spectrum 1, waveform 2, the first spectrum 4, and waveform 7.
            display_sent = 4
            for index, item in enumerate(plan):
                if item is None:
                    stage.push_raw(b"XXXX" + b"\x00" * 40)
                    sent += 1
                    continue
                kind, seq = item
                stage.push_packet(kind, seq, 1000 * (index + 1), 8)
                sent += 1
            self.assertTrue(stage.wait_parsed())
            snap = stage.counters.snapshot()
            kept_packets = stage.frame.drain()
            stats = stage.frame.stats()
            delivered_count = 0
            from src.metrics import Counters, LatencyMeter
            meter = LatencyMeter()
            delivered = Counters()
            delivered_count = _fold(kept_packets, 50_000, meter, delivered)
        finally:
            stage.close()
        malformed = _parse_drops(stage.counters)
        dups = snap.get("duplicate_or_reorder", 0)
        parsed = snap.get("parsed_packets", 0)
        self.assertEqual(sent, parsed + malformed + dups)
        self.assertEqual(stats["pushed"], display_sent)
        self.assertEqual(
            stats["pushed"],
            delivered.snapshot().get("display_frames", 0) + stats["dropped"] + 0,
        )
        self.assertEqual(delivered_count, 1)
        self.assertEqual(snap.get("parsed_audio", 0) > 0, True)
        self.assertNotIn(PacketType.AUDIO, [pkt.type for pkt in kept_packets])


class WorkedExampleTests(unittest.TestCase):
    def test_five_cases_agree(self):
        growth = {"unbounded": 2}
        for policy, capacity, items, now in WORKED:
            g = growth.get(policy, 50)
            self.assertEqual(
                _fields(predict(policy, capacity, items, now=now, growth=g)),
                _fields(predict_alt(policy, capacity, items, now=now, growth=g)),
            )


if __name__ == "__main__":
    unittest.main()
