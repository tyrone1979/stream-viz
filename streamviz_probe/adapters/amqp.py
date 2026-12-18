"""RabbitMQ adapter (AMQP 0-9-1, via pika).

A queue per run, direct routing, the broker's default exchange.  Two connections
rather than one: :class:`pika.BlockingConnection` ownership is per-thread, and
the load generator publishes from a different thread than the one that consumes.
Sharing a connection across the two is the classic way to make an AMQP client
look like a broker that stopped delivering.

Delivery semantics are the broker's default *push*: the consumer never asks for
a specific message, so a saturated consumer accumulates at the broker, not in the
probe -- which is exactly the "view ages while nothing is lost" case the staleness
check is for.  ``auto_ack`` defaults to true so that a slow consumer is not also
holding an unacked window open; ``--option manual_ack=true`` switches to explicit
acks with ``prefetch``.
"""

from __future__ import annotations

import threading
import time
import uuid

from .. import wire
from .base import AdapterUnavailable, OnSample, Source


class AmqpSource(Source):
    name = "amqp"
    requires = ("pika",)

    def __init__(self, address: str, **options):
        super().__init__(address, **options)
        self.queue = options.get("stream") or f"sv.{uuid.uuid4().hex[:8]}"
        self.user = options.get("user", "svprobe")
        self.password = options.get("password", "svprobe")
        self.vhost = options.get("vhost", "/")
        self.prefetch = int(options.get("prefetch", 500))
        self.manual_ack = bool(options.get("manual_ack", False))
        self._pub = None
        self._pub_ch = None
        self._con = None
        self._con_ch = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.published = 0
        self.publish_errors = 0
        self.consume_errors = 0
        self.warmup_s = -1.0

    # -- connection helpers -------------------------------------------------
    def _connect(self):
        import pika
        host, _, port = self.address.partition(":")
        params = pika.ConnectionParameters(
            host=host or "localhost", port=int(port or 5672), virtual_host=self.vhost,
            credentials=pika.PlainCredentials(self.user, self.password),
            heartbeat=30, blocked_connection_timeout=30,
            socket_timeout=10, connection_attempts=3, retry_delay=0.5,
            client_properties={"connection_name": "svprobe"},
        )
        return pika.BlockingConnection(params)

    def open(self) -> None:
        try:
            import pika  # noqa: F401
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise AdapterUnavailable("pip install 'streamviz-probe[amqp]'") from exc

        self._pub = self._connect()
        self._pub_ch = self._pub.channel()
        self._con = self._connect()
        self._con_ch = self._con.channel()
        # Not durable and auto-deleted: the queue is the run's namespace, and a
        # leftover queue from a previous run would replay its backlog into this one.
        self._con_ch.queue_declare(queue=self.queue, durable=False, auto_delete=True,
                                   exclusive=False, arguments={"x-max-length": 1000000})
        self._prime_fetch()

    def _prime_fetch(self, budget: float = 10.0) -> None:
        """Push one frame through the queue and consume it before the sink exists.

        ``queue_declare`` returning is not the same as the broker accepting
        publishes for that queue: a virtual host that is still loading, or an
        exchange that is not visible on this connection yet, answers with a
        channel-level error on the first publish.  The throwaway frame is cheap
        insurance and its cost is reported as ``warmup_s``.
        """
        sentinel = wire.warmup(time.time())
        t0 = time.time()
        while time.time() - t0 < budget:
            self._pub_ch.basic_publish(exchange="", routing_key=self.queue,
                                       body=sentinel,
                                       properties=None)
            for _ in range(50):
                method, _props, body = self._con_ch.basic_get(queue=self.queue, auto_ack=True)
                if method is None:
                    break
                if body == sentinel:
                    self.warmup_s = round(time.time() - t0, 3)
                    return
                # anything else is left over from an earlier attempt; drop it
            time.sleep(0.05)
        raise RuntimeError(f"amqp: no frame came back from queue {self.queue}; "
                           f"refusing to report this run as system loss")

    # -- Source -------------------------------------------------------------
    def publish(self, batch: list[bytes]) -> None:
        ch = self._pub_ch
        for raw in batch:
            try:
                ch.basic_publish(exchange="", routing_key=self.queue, body=raw,
                                 properties=None)
                self.published += 1
            except Exception:
                self.publish_errors += 1
        # pika buffers writes; without this the batch sits in the client until the
        # next call, which the sink would see as jitter that belongs to the probe.
        try:
            self._pub.process_data_events(0)
        except Exception:
            pass

    def start_consume(self, on_sample: OnSample) -> None:
        def on_message(ch, method, _props, body) -> None:
            if body == b"" or len(body) < wire.HEADER_SIZE:
                return
            on_sample(body, time.time())
            if self.manual_ack:
                try:
                    ch.basic_ack(method.delivery_tag)
                except Exception:
                    pass

        self._con_ch.basic_qos(prefetch_count=self.prefetch)
        self._con_ch.basic_consume(queue=self.queue, on_message_callback=on_message,
                                   auto_ack=not self.manual_ack)

        def loop() -> None:
            while not self._stop.is_set():
                try:
                    self._con.process_data_events(time_limit=0.05)
                except Exception:
                    self.consume_errors += 1
                    time.sleep(0.05)

        self._thread = threading.Thread(target=loop, name="amqp-consume", daemon=True)
        self._thread.start()

    def flush(self) -> None:
        try:
            self._pub.process_data_events(0)
        except Exception:
            pass

    def close(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
        for ch, con in ((self._con_ch, self._con), (self._pub_ch, self._pub)):
            try:
                if ch is not None and ch.is_open:
                    ch.close()
            except Exception:
                pass
            try:
                if con is not None and con.is_open:
                    con.close()
            except Exception:
                pass

    def stats(self) -> dict:
        out = {"published": self.published, "publish_errors": self.publish_errors,
               "consume_errors": self.consume_errors, "warmup_s": self.warmup_s,
               "queue": self.queue}
        try:
            ok = self._con_ch.queue_declare(queue=self.queue, durable=False,
                                            auto_delete=True, passive=True)
            out["queue_depth"] = ok.method.message_count
        except Exception:
            pass
        return out
