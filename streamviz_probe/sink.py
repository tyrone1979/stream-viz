"""The consumer pipeline under test.

The sink owns one bounded queue, one admission policy and one fold loop.  Adapter
threads call :meth:`BoundedSink.push`; the fold loop drains at most ``per_tick``
samples per tick, folds them into a view and stamps the freshness of that view.

The counters are chosen so that one identity closes for every policy::

    produced = folded + sink_loss + system_loss + malformed

where ``sink_loss`` is everything the sink threw away (refused, evicted, left in
the queue at shutdown) and ``system_loss`` is what the system under test never
handed over.  ``folded`` counts samples that reached the view, not samples that
were merely admitted.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from . import wire
from .spec import SinkSpec

POLICIES = ("drop_oldest", "drop_newest", "block", "unbounded")


@dataclass
class Counters:
    offered: int = 0
    admitted: int = 0
    folded: int = 0
    dropped_fifo: int = 0
    dropped_hardcap: int = 0
    dropped_block_timeout: int = 0
    malformed: int = 0
    duplicate_deliveries: int = 0
    out_of_order: int = 0
    folds: int = 0
    nonempty_folds: int = 0
    folds_hit_limit: int = 0
    shutdown_discards: int = 0
    residual: int = 0
    max_occupancy: int = 0

    def as_dict(self) -> dict[str, int]:
        return self.__dict__.copy()

    @property
    def sink_loss(self) -> int:
        return (self.dropped_fifo + self.dropped_hardcap + self.dropped_block_timeout
                + self.shutdown_discards + self.residual)


@dataclass
class SinkResult:
    counters: dict[str, int]
    staleness_ms: list[float]
    fold_end_s: list[float]
    discard_age_ms: list[float]
    latency_ms: list[float]
    fold_size: list[int]
    tick_end_s: list[float]
    accepted_max_seq: dict[int, int]
    folded_max_seq: dict[int, int]
    view_seq: dict[int, int]
    view_stamp_s: float
    tick_measured_s: float
    accepted_ts_min: float = 0.0
    accepted_ts_max: float = 0.0
    extra: dict[str, Any] = field(default_factory=dict)


class BoundedSink:
    """Bounded admission queue + fold loop.

    ``policy`` is one of :data:`POLICIES`.  ``unbounded`` is a bounded queue that
    grows to ``growth_factor * capacity`` and then discards the oldest sample,
    counting each hard-cap discard separately.
    """

    def __init__(self, spec: SinkSpec):
        if spec.policy not in POLICIES:
            raise ValueError(f"unknown policy {spec.policy!r}; expected one of {POLICIES}")
        self.spec = spec
        self.limit = spec.capacity * spec.growth_factor if spec.policy == "unbounded" else spec.capacity
        self._q: deque[tuple[bytes, float]] = deque()
        self._cv = threading.Condition()
        self._stop = threading.Event()
        self._closing = False
        self._thread: threading.Thread | None = None
        self.c = Counters()
        self._staleness: list[float] = []
        self._fold_end: list[float] = []
        self._discard_age: list[float] = []
        self._latency: list[float] = []
        self._fold_size: list[int] = []
        self._tick_end: list[float] = []
        self._accepted_max: dict[int, int] = {}
        self._folded_max: dict[int, int] = {}
        self._last_seq: dict[int, int] = {}
        self._view: dict[int, tuple[int, float]] = {}
        self._view_stamp = 0.0
        self._ts_min = float("inf")
        self._ts_max = 0.0
        self._tick_sum = 0.0
        self._tick_n = 0
        self._t0 = 0.0

    # -- producer side ------------------------------------------------------
    def push(self, raw: bytes, arrival: float) -> bool:
        """Offer one sample.  Returns True when the sink admitted it."""
        try:
            seq, channel, ts, _ = wire.decode(raw)
        except ValueError:
            with self._cv:
                self.c.offered += 1
                self.c.malformed += 1
            return False
        if channel == wire.WARMUP_CHANNEL:
            # An adapter's readiness frame that leaked past the prime.  It is not a
            # sample: counting it would let one extra delivery of the warm-up look
            # like a duplicate of sample 0.
            return False
        with self._cv:
            self.c.offered += 1
            if channel in self._last_seq and seq <= self._last_seq[channel]:
                if seq == self._last_seq[channel]:
                    self.c.duplicate_deliveries += 1
                else:
                    self.c.out_of_order += 1
            self._last_seq[channel] = max(seq, self._last_seq.get(channel, -1))
            admitted = self._admit(raw, ts, arrival)
            if admitted:
                self.c.admitted += 1
                self._latency.append((arrival - ts) * 1000.0)
                self._accepted_max[channel] = max(seq, self._accepted_max.get(channel, -1))
                self._ts_min = min(self._ts_min, ts)
                self._ts_max = max(self._ts_max, ts)
                n = len(self._q)
                if n > self.c.max_occupancy:
                    self.c.max_occupancy = n
            return admitted

    def _admit(self, raw: bytes, ts: float, arrival: float) -> bool:
        now = time.time()
        while True:
            if self._closing:
                # The fold loop is gone and the drain may already have run, so a
                # frame queued now would be neither folded nor counted.
                self.c.shutdown_discards += 1
                return False
            n = len(self._q)
            if n < self.limit:
                self._q.append((raw, ts))
                self._cv.notify()
                return True
            policy = self.spec.policy
            if policy == "drop_newest":
                self.c.dropped_fifo += 1
                self._discard_age.append((now - ts) * 1000.0)
                return False
            if policy == "drop_oldest":
                self._drop_head(now, hard=False)
                continue
            if policy == "unbounded":
                self._drop_head(now, hard=True)
                continue
            # block: wait for the fold loop to make room, then drop on timeout
            deadline = now + self.spec.block_timeout_s
            while len(self._q) >= self.limit and not self._closing:
                remaining = deadline - time.time()
                if remaining <= 0:
                    self.c.dropped_block_timeout += 1
                    self._discard_age.append((time.time() - ts) * 1000.0)
                    return False
                self._cv.wait(min(remaining, 0.05))

    def _drop_head(self, now: float, hard: bool) -> None:
        _, ts = self._q.popleft()
        if hard:
            self.c.dropped_hardcap += 1
        else:
            self.c.dropped_fifo += 1
        self._discard_age.append((now - ts) * 1000.0)
        self._cv.notify()

    # -- fold loop ----------------------------------------------------------
    def start(self) -> None:
        self._t0 = time.time()
        self._thread = threading.Thread(target=self._loop, name="sink-fold", daemon=True)
        self._thread.start()

    def _loop(self) -> None:
        tick = self.spec.tick_s
        next_tick = time.time()
        while not self._stop.is_set():
            next_tick += tick
            delay = next_tick - time.time()
            if delay > 0:
                time.sleep(delay)
            batch: list[tuple[bytes, float]] = []
            with self._cv:
                while self._q and len(batch) < self.spec.per_tick:
                    batch.append(self._q.popleft())
                if len(batch) >= self.spec.per_tick and self._q:
                    self.c.folds_hit_limit += 1
                self.c.folds += 1
                self._cv.notify_all()
            t_fold = time.time()
            if self._tick_end:
                self._tick_sum += t_fold - self._tick_end[-1]
                self._tick_n += 1
            self._tick_end.append(t_fold)
            if batch:
                newest = 0.0
                for raw, _arrival in batch:
                    seq, channel, ts0, _ = wire.decode(raw)
                    self._fold_view(seq, channel, ts0)
                    self._folded_max[channel] = max(seq, self._folded_max.get(channel, -1))
                    newest = max(newest, ts0)
                self.c.folded += len(batch)
                self.c.nonempty_folds += 1
                self._fold_size.append(len(batch))
                self._staleness.append((t_fold - newest) * 1000.0)
                self._fold_end.append(t_fold)
                self._view_stamp = t_fold
            if self._stop.is_set():
                break

    def _fold_view(self, seq: int, channel: int, ts: float) -> None:
        """Fold one accepted sample into the view.  Overridden by sink mutants."""
        cur = self._view.get(channel)
        if cur is None or seq >= cur[0]:
            self._view[channel] = (seq, ts)

    def stop(self, drain: bool = True) -> SinkResult:
        self._stop.set()
        with self._cv:
            self._closing = True
            self._cv.notify_all()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
        if drain:
            with self._cv:
                while self._q:
                    self._q.popleft()
                    self.c.shutdown_discards += 1
                self.c.residual = len(self._q)
        return SinkResult(
            counters=self.c.as_dict(),
            staleness_ms=self._staleness,
            fold_end_s=self._fold_end,
            discard_age_ms=self._discard_age,
            latency_ms=self._latency,
            fold_size=self._fold_size,
            tick_end_s=self._tick_end,
            accepted_max_seq=dict(self._accepted_max),
            folded_max_seq=dict(self._folded_max),
            view_seq={ch: v[0] for ch, v in self._view.items()},
            view_stamp_s=self._view_stamp,
            tick_measured_s=(self._tick_sum / self._tick_n) if self._tick_n else 0.0,
            accepted_ts_min=0.0 if self._ts_min == float("inf") else self._ts_min,
            accepted_ts_max=self._ts_max,
        )

    # -- introspection ------------------------------------------------------
    def qsize(self) -> int:
        with self._cv:
            return len(self._q)
