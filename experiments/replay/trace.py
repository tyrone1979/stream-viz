"""Headless consumer that records each tick without changing the fold."""

from __future__ import annotations

import time
from typing import List

from src.visualizer import DrainThread


class TracingDrain(DrainThread):
    """Same fold as ``DrainThread``, plus a per-tick record.

    The residual budget is ``time.sleep``. On Windows, ``Event.wait(0.020)``
    returns in about 30 ms, while ``time.sleep(0.020)`` returns in about
    20.5 ms. That longer wait changes the offered load wherever the fold
    finishes inside the 20 ms budget.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.ticks: List[dict] = []
        self.shutdown_seqs: List[int] = []
        self.record_seqs = False
        self._t0 = time.perf_counter()

    def run(self) -> None:
        budget = max(1.0 / self.refresh_hz, self.consumer_delay_ms / 1000.0)
        try:
            while not self.stop_event.is_set():
                started = time.perf_counter()
                occupancy = len(self.frame_buffer)
                packets = self.frame_buffer.drain()
                if packets:
                    self._consume(packets)
                spent = time.perf_counter() - started
                row = {
                    "t_ms": round((started - self._t0) * 1000.0, 1),
                    "occupancy_before": occupancy,
                    "packets": len(packets) if packets else 0,
                    "fold_ms": round(spent * 1000.0, 3),
                }
                if packets and self.staleness is not None and self.staleness._samples:
                    row["staleness_ms"] = round(float(self.staleness._samples[-1]), 3)
                if self.record_seqs and packets:
                    row["seqs"] = [int(pkt.seq) for pkt in packets]
                self.ticks.append(row)
                remaining = budget - spent
                if remaining > 0.0:
                    time.sleep(remaining)
        finally:
            residual = self.frame_buffer.drain()
            if residual:
                self.counters.inc("dropped_at_shutdown", len(residual))
                if self.record_seqs:
                    self.shutdown_seqs = [int(pkt.seq) for pkt in residual]


def tracing_factory(pipeline):
    cfg = pipeline.config
    return TracingDrain(
        frame_buffer=pipeline.frame_buffer,
        ready_signal=pipeline.ready_signal,
        counters=pipeline.counters,
        latency=pipeline.display_latency,
        stop_event=pipeline.stop_event,
        refresh_hz=cfg.refresh_hz,
        staleness=pipeline.staleness,
        consumer_delay_ms=cfg.consumer_delay_ms,
        history=cfg.history,
        n_bins=cfg.n_bins,
        n_channels=cfg.n_channels,
    )
