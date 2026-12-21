"""Apache RocketMQ adapter (official C++ binding via the ``rocketmq`` package).

A topic and a consumer group per run.  RocketMQ is push-based at the protocol
level -- the broker long-polls the client -- so a slow consumer shows up as
broker-side backlog and a growing ``Diff`` rather than as client-side queueing:
again the "nothing lost, the view ages" case.

Three details are specific to this client binding and cost time if assumed wrong:

* the name-server setter is ``set_namesrv_addr`` (not ``set_name_server_address``,
  which is the Java API's name);
* ``PushConsumer.start()`` *blocks* until ``shutdown()``: it has to own a thread of
  its own, and ``close()`` must shut the consumer down rather than join a thread
  that will never return on its own;
* ``send_oneway`` is the only fire-and-forget publish the binding offers, so it is
  the default here.  ``send_sync`` is a synchronous round trip per frame and makes
  the adapter, not the system, the throughput limit -- available as
  ``--option oneway=false`` when an acknowledged publish is what you want to
  measure.
* **the binding's message body is a C string**: a body that starts with a zero byte
  is rejected as "empty", and a body with an embedded zero byte is truncated at it
  (`ab\\x00cd` arrives as `ab`).  The probe's frames are binary and begin with an
  eight-byte counter, so frames are base64-encoded on the way in and decoded on the
  way out.  That is the adapter's framing, not part of the measurement: what the
  sink sees is the byte string the load generator produced.

Consumer groups are not deleted by the binding, so the broker accumulates one
inert group per run (visible in ``mqadmin consumerProgress``).
"""

from __future__ import annotations

import base64
import collections
import threading
import time
import uuid

from .. import wire
from .base import AdapterUnavailable, OnSample, Source


class RocketMqSource(Source):
    name = "rocketmq"
    requires = ("rocketmq",)

    def __init__(self, address: str, **options):
        super().__init__(address, **options)
        tag = uuid.uuid4().hex[:8]
        self.topic = options.get("stream") or f"svprobe_{tag}"
        self.group = options.get("group") or f"svprobe_g_{tag}"
        self.producer_id = options.get("producer_id") or f"svprobe_p_{tag}"
        self.timeout_ms = int(options.get("timeout_ms", 3000))
        self.oneway = bool(options.get("oneway", True))
        self._producer = None
        self._consumer = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._drain: threading.Thread | None = None
        self._buf: collections.deque = collections.deque()
        self._lock = threading.Lock()
        self.sent = 0
        self.send_errors = 0
        self.received = 0
        self.decode_errors = 0
        self.consumer_error = ""
        self.last_error = ""
        self.warmup_s = -1.0

    def open(self) -> None:
        try:
            from rocketmq.client import Producer, PushConsumer
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise AdapterUnavailable("pip install 'streamviz-probe[rocketmq]'") from exc

        self._producer = Producer(self.producer_id)
        self._producer.set_namesrv_addr(self.address)
        self._producer.set_timeout(self.timeout_ms)
        self._producer.start()

        # Order matters: a consumer that subscribes to a topic the broker does not
        # have yet receives no route and refreshes on a 30 s timer, so the whole run
        # would pass without a single delivery.  The first acknowledged send creates
        # the topic; only then is the consumer worth starting.
        sentinel = wire.warmup(time.time())
        if not self._send(sentinel, sync=True):
            raise RuntimeError(f"rocketmq: could not create topic {self.topic} "
                               f"({self.last_error or 'send failed'})")

        self._consumer = PushConsumer(self.group)
        self._consumer.set_namesrv_addr(self.address)
        self._consumer.subscribe(self.topic, self._on_message)
        # start() blocks in this binding: it owns the thread, we only watch it.
        self._thread = threading.Thread(target=self._run_consumer,
                                        name="rocketmq-consume", daemon=True)
        self._thread.start()
        self._prime_fetch(sentinel=sentinel)

    def _run_consumer(self) -> None:
        try:
            self._consumer.start()
        except Exception as exc:  # keep the reason: a silent death looks like loss
            self.consumer_error = f"{type(exc).__name__}: {exc}"

    def _on_message(self, msg) -> None:
        self.received += 1
        body = getattr(msg, "body", None)
        if body is None:
            body = getattr(msg, "get_body", lambda: b"")()
        try:
            raw = base64.b64decode(body, validate=False)
        except Exception:
            self.decode_errors += 1
            raw = body  # the sink counts it as malformed; the run says why
        with self._lock:
            self._buf.append((raw, time.time()))

    def _drain_sentinel(self, sentinel: bytes, budget: float) -> bool:
        t0 = time.time()
        while time.time() - t0 < budget:
            with self._lock:
                for i, (raw, _ts) in enumerate(self._buf):
                    if raw == sentinel:
                        del self._buf[i]
                        return True
            time.sleep(0.01)
        return False

    def _send(self, raw: bytes, sync: bool | None = None) -> bool:
        from rocketmq.client import Message, SendStatus
        msg = Message(self.topic)
        msg.set_body(base64.b64encode(raw))
        use_sync = self.oneway is False if sync is None else sync
        try:
            if not use_sync:
                self._producer.send_oneway(msg)
                return True
            res = self._producer.send_sync(msg)
            if getattr(res, "status", SendStatus.OK) != SendStatus.OK:
                self.send_errors += 1
                return False
            return True
        except Exception as exc:
            self.send_errors += 1
            # Keep the first reason: "0 sent, 30 errors" without the reason is a
            # number that cannot be acted on.
            if not self.last_error:
                self.last_error = f"{type(exc).__name__}: {exc}"
            return False

    def _prime_fetch(self, budget: float = 30.0, sentinel: bytes | None = None) -> None:
        """Wait for the sentinel that was published before the consumer started.

        The topic already exists by now (``open()`` created it), so subscription
        resolves a route immediately; a brand-new consumer group starts at the
        first offset, which is why the sentinel does not have to be re-published.
        One frame all the way through is the proof that the path works -- and if it
        never arrives, this raises instead of letting the run blame the system.
        """
        sentinel = sentinel if sentinel is not None else wire.warmup(time.time())
        t0 = time.time()
        while time.time() - t0 < budget:
            if self.consumer_error:
                raise RuntimeError(f"rocketmq consumer failed: {self.consumer_error}")
            if self._drain_sentinel(sentinel, 0.5):
                self.warmup_s = round(time.time() - t0, 3)
                return
            # Re-publishing costs one frame and covers the case where the broker
            # discarded the pre-subscription one (retention, empty queue).
            self._send(sentinel, sync=True)
            if self._drain_sentinel(sentinel, 1.0):
                self.warmup_s = round(time.time() - t0, 3)
                return
        raise RuntimeError(f"rocketmq: no frame came back on {self.topic} "
                           f"(sent={self.sent}, errors={self.send_errors}, "
                           f"first error: {self.last_error or 'none'}); refusing "
                           f"to report this run as system loss")

    def publish(self, batch: list[bytes]) -> None:
        for raw in batch:
            if self._send(raw):
                self.sent += 1

    def start_consume(self, on_sample: OnSample) -> None:
        def loop() -> None:
            # Keep handing frames over until stopped *and* empty: a frame the client
            # already received belongs to the sink, not to the system's loss.
            while True:
                # Batch the hand-off so the probe's own per-frame cost stays out of
                # the staleness numbers; the callback is the system's delivery point.
                batch = []
                with self._lock:
                    while self._buf:
                        batch.append(self._buf.popleft())
                for raw, ts in batch:
                    if len(raw) < wire.HEADER_SIZE:
                        continue
                    on_sample(raw, ts)
                if not batch:
                    if self._stop.is_set():
                        return
                    time.sleep(0.002)

        self._drain = threading.Thread(target=loop, name="rocketmq-drain", daemon=True)
        self._drain.start()

    def close(self) -> None:
        # shutdown() is what makes the consumer thread's start() return; calling
        # shutdown before start is legal in this binding and simply fails to start.
        for obj in (self._consumer, self._producer):
            try:
                if obj is not None:
                    obj.shutdown()
            except Exception:
                pass
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
        if self._drain is not None:
            self._drain.join(timeout=30.0)

    def stats(self) -> dict:
        return {"sent": self.sent, "send_errors": self.send_errors,
                "received": self.received, "decode_errors": self.decode_errors,
                "topic": self.topic, "group": self.group,
                "oneway": self.oneway, "consumer_error": self.consumer_error,
                "warmup_s": self.warmup_s}
