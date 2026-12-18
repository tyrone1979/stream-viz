"""NATS adapter (core NATS and JetStream).

Two modes, because they fail differently and both are worth testing:

``core=False`` (default)
    JetStream with a durable pull consumer.  The stream persists, so a slow sink
    costs freshness, not delivery.

``core=True``
    Plain publish/subscribe.  The server keeps no buffer per subscriber; a
    consumer that cannot keep up loses messages and the server reports it as a
    slow consumer.  This is the only adapter in which the system itself drops
    data, so it is the interesting case for a loss oracle.

The producer publishes without waiting for a per-message acknowledgement and
flushes once per batch: the round trip is what a real publisher pays, and the
flush keeps the batch inside the server's window.
"""

from __future__ import annotations

import asyncio
import threading
import time
import uuid

from .base import AdapterUnavailable, OnSample, Source


class NatsSource(Source):
    name = "nats"
    requires = ("nats",)

    def __init__(self, address: str, **options):
        super().__init__(address, **options)
        # One subject and stream per run unless the caller pins them, so that a
        # durable consumer never replays the history of an earlier run.
        self.subject = options.get("stream") or f"sv.{uuid.uuid4().hex[:8]}"
        self._own_stream = "stream" not in options and "stream_name" not in options
        self.stream_name = options.get("stream_name") or self.subject.replace(".", "_").upper()
        self.core = bool(options.get("core", False))
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._nc = None
        self._js = None
        self._psub = None
        self._stop = threading.Event()
        self.publish_errors = 0
        self.consume_errors = 0
        self.slow_consumer_errors = 0
        self.fatal = ""
        self.delivered = 0
        self.pending_after = 0

    # -- lifecycle ----------------------------------------------------------
    def open(self) -> None:
        try:
            import nats  # noqa: F401
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise AdapterUnavailable("pip install 'streamviz-probe[nats]'") from exc
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, name="nats-loop", daemon=True)
        self._thread.start()
        fut = asyncio.run_coroutine_threadsafe(self._connect(), self._loop)
        fut.result(60)

    async def _connect(self) -> None:
        import nats
        from nats.js.api import StreamConfig
        self._nc = await nats.connect(self.address, max_reconnect_attempts=-1,
                                      reconnect_time_wait=0.2, error_cb=self._on_error,
                                      allow_reconnect=True)
        if not self.core:
            self._js = self._nc.jetstream()
            try:
                await self._js.stream_info(self.stream_name)
            except Exception:
                await self._js.add_stream(StreamConfig(name=self.stream_name,
                                                       subjects=[self.subject],
                                                       num_replicas=3))
            self._psub = await self._js.pull_subscribe(self.subject,
                                                       durable=f"svprobe_{self.stream_name.lower()}",
                                                       stream=self.stream_name)

    async def _on_error(self, exc) -> None:
        text = str(exc).lower()
        if "slow consumer" in text:
            self.slow_consumer_errors += 1
        else:
            self.consume_errors += 1

    # -- data path ----------------------------------------------------------
    def publish(self, batch: list[bytes]) -> None:
        if self._loop is None:
            return
        fut = asyncio.run_coroutine_threadsafe(self._publish(batch), self._loop)
        try:
            fut.result(30)
        except Exception:
            self.publish_errors += len(batch)

    async def _publish(self, batch: list[bytes]) -> None:
        for raw in batch:
            await self._nc.publish(self.subject, raw)
        await self._nc.flush()
        self.pending_after = self._nc.pending_data_size

    def start_consume(self, on_sample: OnSample) -> None:
        fut = asyncio.run_coroutine_threadsafe(self._consume(on_sample), self._loop)
        self._consume_task = fut

        def _swallow(f):
            if f.cancelled():
                return
            exc = f.exception()
            if exc is not None and not isinstance(exc, (asyncio.CancelledError, GeneratorExit)):
                self.fatal = f"{type(exc).__name__}: {exc}"

        fut.add_done_callback(_swallow)

    async def _consume(self, on_sample: OnSample) -> None:
        if self.core:
            async def cb(msg):
                self.delivered += 1
                on_sample(msg.data, time.time())
            await self._nc.subscribe(self.subject, cb=cb)
            while not self._stop.is_set():
                await asyncio.sleep(0.05)
            return
        while not self._stop.is_set():
            try:
                msgs = await self._psub.fetch(500, timeout=0.05)
            except Exception:
                continue
            for msg in msgs:
                self.delivered += 1
                on_sample(msg.data, time.time())
                try:
                    await msg.ack()
                except Exception:
                    pass

    def close(self) -> None:
        self._stop.set()
        if self._loop is None:
            return
        task = getattr(self, "_consume_task", None)
        if task is not None:
            # Let the coroutine leave its loop on the flag first: cancelling a task
            # that is inside the client library surfaces as a CancelledError
            # traceback that has nothing to do with the measurement.
            try:
                task.result(timeout=1.0)
            except Exception:
                pass
        if self._own_stream:
            try:
                fut = asyncio.run_coroutine_threadsafe(self._js.delete_stream(self.stream_name), self._loop)
                fut.result(10)
            except Exception:
                pass
        try:
            fut = asyncio.run_coroutine_threadsafe(self._nc.close(), self._loop)
            fut.result(10)
        except Exception:
            pass
        self._loop.call_soon_threadsafe(self._loop.stop)
        if self._thread is not None:
            self._thread.join(timeout=3.0)

    def stats(self) -> dict:
        out = {"publish_errors": self.publish_errors, "consume_errors": self.consume_errors,
               "slow_consumer_errors": self.slow_consumer_errors,
               "delivered_by_adapter": self.delivered, "fatal": self.fatal}
        if self._nc is not None:
            try:
                out["dropped_by_server"] = self._nc.stats.get("dropped", 0)
            except Exception:
                pass
        return out
