"""Planted faults, used to measure what the checks can and cannot detect.

A mutant wraps a real adapter and breaks one property on purpose: it drops a frame
without saying so, delivers a frame twice, reorders a window, or adds a constant
delay.  Running a mutant against a real system keeps everything else -- the
transport, the serialisation, the timing -- identical to a healthy run, so a
failing check can only be explained by the planted fault.

Detection is reported as a rate over the mutants, in the spirit of mutation
testing, and specificity is reported as the share of healthy runs that stay green.
"""

from __future__ import annotations

import random
import threading
import time

from .adapters.base import OnSample, Source
from .sink import BoundedSink


class MutantSource(Source):
    """Base class: forwards everything to an inner, healthy adapter."""

    mutant = "none"

    def __init__(self, address: str, inner_cls=None, **options):
        super().__init__(address, **options)
        if inner_cls is None:
            raise ValueError("MutantSource needs inner_cls")
        self._inner = inner_cls(address, **options)

    @property
    def name(self) -> str:  # type: ignore[override]
        return f"{self._inner.name}+{self.mutant}"

    def open(self) -> None:
        self._inner.open()

    def publish(self, batch: list[bytes]) -> None:
        self._inner.publish(self._corrupt_publish(batch))

    def start_consume(self, on_sample: OnSample) -> None:
        self._inner.start_consume(self._corrupt_delivery(on_sample))

    def close(self) -> None:
        self._inner.close()

    def flush(self) -> None:
        """Release anything the mutant is still holding, before the sink closes."""
        self._inner.flush()

    def stats(self) -> dict:
        out = dict(self._inner.stats())
        out["mutant"] = self.mutant
        return out

    # hooks
    def _corrupt_publish(self, batch: list[bytes]) -> list[bytes]:
        return batch

    def _corrupt_delivery(self, on_sample: OnSample) -> OnSample:
        return on_sample


class SilentDrop(MutantSource):
    """Drops every k-th frame before it reaches the system, and never says so."""

    mutant = "silent_drop"

    def __init__(self, address: str, inner_cls=None, every: int = 50, **options):
        super().__init__(address, inner_cls=inner_cls, **options)
        self.every = every
        self._n = 0
        self._dropped = 0

    def _corrupt_publish(self, batch: list[bytes]) -> list[bytes]:
        out = []
        for raw in batch:
            self._n += 1
            if self._n % self.every == 0:
                self._dropped += 1
                continue
            out.append(raw)
        return out

    def stats(self) -> dict:
        out = super().stats()
        out["planted_drops"] = self._dropped
        return out


class Duplicate(MutantSource):
    """Publishes every k-th frame twice."""

    mutant = "duplicate"

    def __init__(self, address: str, inner_cls=None, every: int = 100, **options):
        super().__init__(address, inner_cls=inner_cls, **options)
        self.every = every
        self._n = 0

    def _corrupt_publish(self, batch: list[bytes]) -> list[bytes]:
        out = []
        for raw in batch:
            self._n += 1
            out.append(raw)
            if self._n % self.every == 0:
                out.append(raw)
        return out


class Reorder(MutantSource):
    """Shuffles frames inside a window of ``window`` before publishing."""

    mutant = "reorder"

    def __init__(self, address: str, inner_cls=None, window: int = 16, **options):
        super().__init__(address, inner_cls=inner_cls, **options)
        self.window = window
        self._buf: list[bytes] = []
        self._rng = random.Random(7)

    def _corrupt_publish(self, batch: list[bytes]) -> list[bytes]:
        self._buf.extend(batch)
        out = []
        while len(self._buf) >= self.window:
            chunk = self._buf[: self.window]
            del self._buf[: self.window]
            self._rng.shuffle(chunk)
            out.extend(chunk)
        return out

    def close(self) -> None:
        self.flush()
        super().close()

    def flush(self) -> None:
        if self._buf:  # release the tail so the mutant only reorders, never drops
            tail, self._buf = self._buf, []
            self._inner.publish(tail)


class Delay(MutantSource):
    """Delivers every frame ``delay_ms`` later than the system did.

    Frames are released on a schedule, not slept on one by one, so the mutant adds
    a fixed latency instead of throttling the consumer into a death spiral.
    """

    mutant = "delay"

    def __init__(self, address: str, inner_cls=None, delay_ms: float = 300.0, **options):
        super().__init__(address, inner_cls=inner_cls, **options)
        self.delay_s = delay_ms / 1000.0
        self._pending: list[tuple[float, bytes]] = []
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._on_sample: OnSample | None = None

    def _corrupt_delivery(self, on_sample: OnSample) -> OnSample:
        self._on_sample = on_sample

        def gated(raw: bytes, arrival: float) -> None:
            with self._lock:
                self._pending.append((time.time() + self.delay_s, raw))

        self._thread = threading.Thread(target=self._release_loop, daemon=True)
        self._thread.start()
        return gated

    def _release_loop(self) -> None:
        while not self._stop.is_set():
            now = time.time()
            due: list[tuple[float, bytes]] = []
            with self._lock:
                keep = []
                for deadline, raw in self._pending:
                    (due if deadline <= now else keep).append((deadline, raw))
                self._pending = keep
            for _deadline, raw in due:
                self._on_sample(raw, time.time())
            time.sleep(0.005)

    def close(self) -> None:
        time.sleep(min(self.delay_s, 0.5))  # let the last frames out
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        super().close()


class Outage(MutantSource):
    """Drops every frame published during a 300 ms window starting 2 s into the load."""

    mutant = "outage"

    def __init__(self, address: str, inner_cls=None, at_s: float = 2.0, length_s: float = 0.3, **options):
        super().__init__(address, inner_cls=inner_cls, **options)
        self.at_s = at_s
        self.length_s = length_s
        self._t0: float | None = None
        self._dropped = 0

    def _corrupt_publish(self, batch: list[bytes]) -> list[bytes]:
        if self._t0 is None:
            self._t0 = time.time()  # the first publish is the start of the load
        elapsed = time.time() - self._t0
        if self.at_s <= elapsed < self.at_s + self.length_s:
            self._dropped += len(batch)
            return []
        return batch

    def stats(self) -> dict:
        out = super().stats()
        out["planted_drops"] = self._dropped
        return out


class StaleViewSink(BoundedSink):
    """Sink mutant: the folded view keeps the oldest sample of a channel.

    This is the classic "the display looks calm but is showing old data" bug.  No
    counter changes, so only a view-content check can see it.
    """

    def _fold_view(self, seq: int, channel: int, ts: float) -> None:  # type: ignore[override]
        cur = self._view.get(channel)
        if cur is None or seq <= cur[0]:
            self._view[channel] = (seq, ts)


MUTANTS = {
    "silent_drop": SilentDrop,
    "duplicate": Duplicate,
    "reorder": Reorder,
    "delay": Delay,
    "outage": Outage,
}

SINK_MUTANTS = {"stale_view": StaleViewSink}


def wrap(base_cls, mutant: str):
    if mutant not in MUTANTS:
        raise KeyError(f"unknown mutant {mutant!r}; known: {', '.join(sorted(MUTANTS))}")
    cls = MUTANTS[mutant]

    class Bound(cls):  # type: ignore[misc, valid-type]
        def __init__(self, address: str, **options):
            super().__init__(address, inner_cls=base_cls, **options)

    Bound.__name__ = f"{base_cls.__name__}+{mutant}"
    return Bound
