"""Apache Kafka adapter (tested against a 3-broker KRaft cluster).

The topic is created with a replication factor that follows the cluster size, one
partition, so that the probe sees a single total order.  The consumer is a plain
group consumer with automatic offset commits: the probe measures what the client
library hands to the application, not what is committed.
"""

from __future__ import annotations

import threading
import time
import uuid

from .. import wire
from .base import AdapterUnavailable, OnSample, Source


class KafkaSource(Source):
    name = "kafka"
    requires = ("confluent_kafka",)

    def __init__(self, address: str, **options):
        super().__init__(address, **options)
        # One topic per run unless the caller pins one: a shared topic would replay
        # the history of earlier runs into every new consumer group.
        self.topic = options.get("stream") or f"sv.{uuid.uuid4().hex[:8]}"
        self._own_topic = "stream" not in options
        self._producer = None
        self._consumer = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.acked = 0
        self.produce_errors = 0
        self.consume_errors = 0
        self.fatal = ""
        self.open_ready_s = -1.0
        self.warmup_s = -1.0
        self.ready_errors: list[str] = []
        self._last_offsets: dict[int, int] = {}

    def open(self) -> None:
        try:
            from confluent_kafka import Consumer, KafkaException, Producer
            from confluent_kafka.admin import AdminClient, NewTopic
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise AdapterUnavailable("pip install 'streamviz-probe[kafka]'") from exc

        admin = AdminClient({"bootstrap.servers": self.address})
        meta = admin.list_topics(timeout=15)
        brokers = len(meta.brokers)
        rf = min(3, max(1, brokers))
        if self.topic not in meta.topics:
            fs = admin.create_topics([NewTopic(self.topic, num_partitions=1, replication_factor=rf,
                                               config={"min.insync.replicas": "1"})])
            for _, fut in fs.items():
                try:
                    fut.result(timeout=30)
                except Exception:  # topic may exist already
                    pass
        # A freshly created topic is not on every broker's metadata yet.  Subscribing
        # into that gap makes librdkafka reset the offset against a broker that
        # answers UNKNOWN_TOPIC_OR_PARTITION, retry ten times on the fast interval and
        # then back off for minutes -- a run would then see no frame at all, with no
        # error surfaced.  Wait for a leader before subscribing.
        deadline = time.time() + 30
        while time.time() < deadline:
            md = admin.list_topics(self.topic, timeout=5)
            tp = md.topics.get(self.topic)
            if tp is not None and tp.error is None and tp.partitions and \
                    all(p.leader != -1 for p in tp.partitions.values()):
                break
            time.sleep(0.05)

        # Subscribe, then insist on a usable fetch position.  Assignment alone is not
        # readiness, and a consumer that cannot resolve an offset would deliver
        # nothing for the whole run -- an artefact of the probe, not of the system.
        t_ready = time.time()
        for attempt in range(3):
            self._consumer = self._new_consumer()
            self._consumer.subscribe([self.topic])
            if self._ready(6.0):
                self.open_ready_s = time.time() - t_ready
                break
            try:
                self._consumer.close()
            except Exception:
                pass
            self.open_ready_s = -1.0
        if self.open_ready_s < 0:
            raise RuntimeError(
                f"kafka consumer could not resolve a fetch position for {self.topic} "
                f"after 3 attempts; refusing to report this run as system loss")

        self._producer = Producer({
            "bootstrap.servers": self.address,
            "linger.ms": 2,
            "batch.num.messages": 20000,
            "queue.buffering.max.messages": 2000000,
            "queue.buffering.max.kbytes": 524288,
            "acks": "1",
            "compression.type": "none",
            "enable.idempotence": False,
        })
        # Warm the producer's metadata cache.  Without this the first frames queue
        # behind a metadata round trip for a topic the producer has never seen, and
        # 10-12 frames get charged a few hundred milliseconds that belong to the
        # probe's own start-up, not to the system.
        pmd = self._producer.list_topics(self.topic, timeout=10)
        tp = pmd.topics.get(self.topic)
        if tp is None or any(p.leader == -1 for p in tp.partitions.values()):
            raise RuntimeError(f"producer cannot see a leader for {self.topic}")

        self._prime_fetch()

    def _prime_fetch(self, budget: float = 8.0) -> None:
        """Block until one frame has travelled the whole path.

        Assignment plus a watermark lookup still does not prove that the consumer
        is fetching: librdkafka can spend most of a second in its metadata
        back-off after a topic appears, and every frame produced in that window
        lands in a burst once fetching starts.  That delay belongs to the probe's
        start-up, not to the system, but a run that starts the load immediately
        charges it to the system as a ~0.75 s latency spike on the first percent
        of frames.

        So one throwaway frame is pushed through and consumed here, before the
        sink exists; it never reaches the accounting.  The time it takes is
        reported as ``warmup_s``.
        """
        sentinel = wire.warmup(time.time())
        self._producer.produce(self.topic, value=sentinel, callback=self._on_delivery)
        self._producer.flush(5.0)
        t0 = time.time()
        while time.time() - t0 < budget:
            msg = self._consumer.poll(0.05)
            if msg is None or msg.error() is not None:
                continue
            if msg.value() == sentinel:
                break
        self.warmup_s = round(time.time() - t0, 3)

    _CONSUMER_BASE = {
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
        "enable.auto.offset.store": True,
        "fetch.wait.max.ms": 2,
        "fetch.min.bytes": 1,
        "max.partition.fetch.bytes": 65536,
        "queued.max.messages.kbytes": 65536,
        "session.timeout.ms": 20000,
        "allow.auto.create.topics": False,
        # A topic created a few milliseconds ago is not in every broker's metadata
        # yet.  Without a short refresh age, librdkafka answers UNKNOWN_TOPIC_OR_PARTITION,
        # exhausts its ten fast retries and then waits for the slow interval, which
        # outlives the whole run: the consumer would deliver nothing while the
        # system is blamed for losing every frame.
        "metadata.max.age.ms": 5000,
        "topic.metadata.refresh.interval.ms": 1000,
        "topic.metadata.refresh.fast.interval.ms": 100,
    }

    def _new_consumer(self):
        from confluent_kafka import Consumer
        cfg = dict(self._CONSUMER_BASE)
        cfg["bootstrap.servers"] = self.address
        cfg["group.id"] = f"svprobe-{uuid.uuid4().hex[:12]}"
        return Consumer(cfg)

    def _ready(self, timeout: float) -> bool:
        """True once the consumer holds a partition and can resolve its offsets."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            parts = self._consumer.assignment()
            if parts:
                try:
                    for tp in parts:
                        self._consumer.get_watermark_offsets(tp, timeout=2, cached=False)
                    return True
                except Exception as exc:
                    if len(self.ready_errors) < 3:
                        self.ready_errors.append(f"{type(exc).__name__}: {exc}")
            self._consumer.poll(0.05)
        return False

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self.produce_errors += 1
        else:
            self.acked += 1

    def publish(self, batch: list[bytes]) -> None:
        p = self._producer
        for raw in batch:
            while True:
                try:
                    p.produce(self.topic, value=raw, callback=self._on_delivery)
                    break
                except BufferError:
                    p.poll(0.05)
                except Exception:
                    self.produce_errors += 1
                    break
        p.poll(0)

    def start_consume(self, on_sample: OnSample) -> None:
        def loop() -> None:
            while not self._stop.is_set():
                try:
                    msg = self._consumer.poll(0.02)
                except Exception as exc:  # keep the reason, a silent death looks like loss
                    self.fatal = f"{type(exc).__name__}: {exc}"
                    return
                if msg is None:
                    continue
                if msg.error():
                    self.consume_errors += 1
                    continue
                self._last_offsets[msg.partition()] = msg.offset()
                on_sample(msg.value(), time.time())

        self._thread = threading.Thread(target=loop, name="kafka-consume", daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
        try:
            self._producer.flush(10)
        except Exception:
            pass
        try:
            self._consumer.close()
        except Exception:
            pass
        if self._own_topic:
            try:
                from confluent_kafka.admin import AdminClient
                admin = AdminClient({"bootstrap.servers": self.address})
                for _, fut in admin.delete_topics([self.topic]).items():
                    fut.result(timeout=15)
            except Exception:
                pass

    def stats(self) -> dict:
        # Only counters maintained in Python: the consumer object belongs to the
        # polling thread, and asking it for its assignment or committed offsets
        # from here can deadlock against poll().
        return {"acked": self.acked, "produce_errors": self.produce_errors,
                "consume_errors": self.consume_errors,
                "fatal": self.fatal,
                "open_ready_s": round(self.open_ready_s, 3),
                "warmup_s": self.warmup_s,
                "ready_errors": self.ready_errors,
                "last_offsets": dict(self._last_offsets)}
