"""etcd adapter over gRPC (``etcd3`` client).

The HTTP/JSON gateway was tried first and rejected: it silently stops forwarding
watch events after a few hundred revisions while the connection stays open, which
would be reported as system loss caused by the probe's client rather than by
etcd.  The gRPC watch does not have that failure mode.

Each frame is one ``Put`` and therefore one Raft round trip; the write path is
what a KV store offers as a stream, and the probe measures it as such.  The watch
resumes from the last revision it parsed, so a reconnect cannot skip events.
"""

from __future__ import annotations

import os
import threading
import time
import uuid

from .base import AdapterUnavailable, OnSample, Source

# etcd3 ships protobuf stubs generated before protobuf 3.19; the pure-python
# implementation accepts them, and the message rate here is far below its limit.
os.environ.setdefault("PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION", "python")


class EtcdSource(Source):
    name = "etcd"
    requires = ("etcd3",)

    def __init__(self, address: str, **options):
        super().__init__(address, **options)
        self.prefix = options.get("stream") or f"/svprobe/{uuid.uuid4().hex[:8]}/"
        self._host, _, self._port = address.partition(":")
        self._port = int(self._port or 2379)
        self._client = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._seq = 0
        self._last_rev = 0
        self.publish_errors = 0
        self.watch_reconnects = 0

    def open(self) -> None:
        try:
            import etcd3
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise AdapterUnavailable("pip install 'streamviz-probe[etcd]'") from exc
        self._client = etcd3.client(host=self._host, port=self._port, timeout=10)
        self._client.put(self.prefix + "probe-ready", b"")

    def _key(self, seq: int) -> str:
        return f"{self.prefix}{seq:012d}"

    def publish(self, batch: list[bytes]) -> None:
        for raw in batch:
            try:
                self._client.put(self._key(self._seq), raw)
                self._seq += 1
            except Exception:
                self.publish_errors += 1

    def start_consume(self, on_sample: OnSample) -> None:
        def loop() -> None:
            while not self._stop.is_set():
                try:
                    self._watch_once(on_sample)
                except Exception:
                    self.watch_reconnects += 1
                time.sleep(0.05)

        self._thread = threading.Thread(target=loop, name="etcd-watch", daemon=True)
        self._thread.start()

    def _watch_once(self, on_sample: OnSample) -> None:
        events, cancel = self._client.watch_prefix(self.prefix,
                                                  start_revision=self._last_rev + 1)
        try:
            for event in events:
                if self._stop.is_set():
                    return
                value = getattr(event, "value", None)
                if value:
                    self._last_rev = max(self._last_rev, int(getattr(event, "mod_revision", 0)))
                    on_sample(value, time.time())
        finally:
            try:
                cancel()
            except Exception:
                pass

    def close(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)

    def stats(self) -> dict:
        return {"publish_errors": self.publish_errors,
                "watch_reconnects": self.watch_reconnects,
                "last_revision": self._last_rev,
                "written": self._seq}
