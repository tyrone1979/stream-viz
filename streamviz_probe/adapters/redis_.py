"""Redis adapter (Streams, single instance or cluster).

XADD in a pipeline keeps the producer off the per-message round trip; XREAD BLOCK
is the consumer.  Blocks are read from the last seen id, so nothing is skipped by
the client even when the sink is saturated -- what the sink discards is a sink
decision, and what is missing from the stream is a system decision.
"""

from __future__ import annotations

import threading
import time
import uuid

from .base import AdapterUnavailable, OnSample, Source


class RedisSource(Source):
    name = "redis"
    requires = ("redis",)

    def __init__(self, address: str, **options):
        super().__init__(address, **options)
        self.stream = options.get("stream") or f"sv:{uuid.uuid4().hex[:8]}"
        self.mode = options.get("mode", "standalone")
        self._r = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._last_id = "0-0"
        self.publish_errors = 0
        self.consume_errors = 0

    def open(self) -> None:
        try:
            import redis
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise AdapterUnavailable("pip install 'streamviz-probe[redis]'") from exc
        host, _, port = self.address.partition(":")
        if self.mode == "cluster":
            nodes = [{"host": host, "port": int(port or 7000)}]
            self._r = redis.RedisCluster(startup_nodes=nodes, decode_responses=False,
                                         socket_timeout=10, cluster_error_retry_attempts=5)
        else:
            self._r = redis.Redis(host=host, port=int(port or 6379), decode_responses=False,
                                  socket_timeout=10, health_check_interval=5)
        self._r.ping()

    def publish(self, batch: list[bytes]) -> None:
        try:
            pipe = self._r.pipeline(transaction=False)
            for raw in batch:
                pipe.xadd(self.stream, {"d": raw})
            pipe.execute()
        except Exception:
            self.publish_errors += len(batch)

    def start_consume(self, on_sample: OnSample) -> None:
        def loop() -> None:
            while not self._stop.is_set():
                try:
                    res = self._r.xread({self.stream: self._last_id}, count=2000, block=100)
                except Exception:
                    self.consume_errors += 1
                    time.sleep(0.05)
                    continue
                if not res:
                    continue
                for _stream, entries in res:
                    for entry_id, fields in entries:
                        self._last_id = entry_id.decode() if isinstance(entry_id, bytes) else entry_id
                        raw = fields.get(b"d")
                        if raw is not None:
                            on_sample(raw, time.time())

        self._thread = threading.Thread(target=loop, name="redis-consume", daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
        try:
            self._r.close()
        except Exception:
            pass

    def stats(self) -> dict:
        out = {"publish_errors": self.publish_errors, "consume_errors": self.consume_errors,
               "last_id": self._last_id}
        try:
            out["stream_length"] = self._r.xlen(self.stream)
        except Exception:
            pass
        return out
