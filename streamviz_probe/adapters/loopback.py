"""In-process adapter.

Delivers frames straight back to the sink with no system in between.  It exists so
that the sink, the checks and the report can be exercised without any external
service, and so that a new user can verify an installation in one command.
"""

from __future__ import annotations

import queue
import threading
import time

from .base import OnSample, Source


class LoopbackSource(Source):
    name = "loopback"
    requires = ()

    def __init__(self, address: str = "", **options):
        super().__init__(address, **options)
        self._q: queue.Queue[bytes] = queue.Queue()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def open(self) -> None:
        pass

    def publish(self, batch: list[bytes]) -> None:
        for raw in batch:
            self._q.put(raw)

    def start_consume(self, on_sample: OnSample) -> None:
        def loop() -> None:
            while True:
                try:
                    raw = self._q.get(timeout=0.02)
                except queue.Empty:
                    if self._stop.is_set():
                        return
                    continue
                on_sample(raw, time.time())

        self._thread = threading.Thread(target=loop, name="loopback", daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=30.0)

    def stats(self) -> dict:
        return {"queued": self._q.qsize()}
