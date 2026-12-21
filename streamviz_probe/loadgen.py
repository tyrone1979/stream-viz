"""Offered-load generator.

The generator is a deadline-free rate controller: it integrates the instantaneous
rate of a :class:`~streamviz_probe.spec.LoadSpec` and publishes whole samples as
soon as they are due.  Batching is left to the adapter, so a system that supports
multi-key transactions (etcd, Consul, Kafka) is not penalised for per-message
round trips.
"""

from __future__ import annotations

import time

from . import wire
from .spec import LoadSpec


class LoadGenerator:
    def __init__(self, source, load: LoadSpec, batch_max: int = 4, started_at: float | None = None):
        self.source = source
        self.load = load
        self.batch_max = max(1, batch_max)
        self.started_at = started_at

    def run(self, stop_flag=None) -> dict:
        load = self.load
        recording = None
        if load.dataset_path:
            from .datasets import open_recording
            recording = open_recording(load.dataset_path, load.dataset_format,
                                       load.dataset_options)
        payload = b"x" * max(0, load.payload_bytes)
        channels = recording.channels if recording is not None else load.channels
        chan_seq = [0] * max(1, channels)
        count = 0
        t0 = time.time()
        last = t0
        debt = 0.0
        produced_batches = 0
        total_s = load.duration_s + max(0.0, load.tail_s)
        count_main = 0
        while True:
            now = time.time()
            elapsed = now - t0
            if elapsed >= total_s:
                break
            if count_main == 0 and elapsed >= load.duration_s:
                count_main = count
                # Frames the main phase could not publish are not owed to the tail.
                debt = 0.0
            if stop_flag is not None and stop_flag.is_set():
                break
            dt = now - last
            last = now
            rate = load.rate_at(elapsed)
            # A generator that falls behind catches up by at most one second of load.
            debt = min(debt + rate * dt, max(float(self.batch_max), rate))
            n = min(int(debt), self.batch_max)
            if n > 0:
                debt -= n
                batch = []
                for _ in range(n):
                    ch = count % len(chan_seq)
                    seq = chan_seq[ch]
                    chan_seq[ch] += 1
                    body = payload
                    if recording is not None:
                        body = recording.pack(recording.next_row())
                    batch.append(wire.encode(seq, ch, time.time(), body))
                    count += 1
                self.source.publish(batch)
                produced_batches += 1
            else:
                time.sleep(0.001)
        elapsed = time.time() - t0
        return {
            "produced": count,
            "per_channel": list(chan_seq),
            "duration_s": elapsed,
            "achieved_rate": (count_main or count) / load.duration_s if load.duration_s > 0 else 0.0,
            "batches": produced_batches,
            "target_rate": load.rate,
            "t0": t0,
            "t_end": t0 + load.duration_s,
            "t_end_all": time.time(),
            "dataset": recording.summary() if recording is not None else None,
        }
