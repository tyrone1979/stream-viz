"""Stream-processing engines as systems under test (Spark Structured Streaming, Flink).

A log or a broker moves bytes; an engine *changes* them.  To measure the second
kind the probe publishes into an upstream topic and consumes from a downstream
one, with a deployed job in between::

    svprobe --publish--> [ in topic ] --job--> [ out topic ] --consume--> svprobe

Everything the probe measures is end to end across the job, so the number means
"how old is the newest record that survived the pipeline", which is the question a
dashboard owner actually has.

Two consequences, both deliberate:

* the topics are *pinned* (``svprobe.in`` / ``svprobe.out`` by default) because
  the job is deployed once and subscribes by name; a per-run topic would need a
  per-run job submission, and a 20 s job start inside every 8 s run would be the
  only thing measured;
* the consumer starts at the *end* of the out topic, not at its beginning, so a
  previous run's records are not replayed into this one.  That is why the run
  primes the path with one throwaway frame instead of trusting a subscribe call:
  ``open()`` is only finished when a frame has crossed the job and come back.

The job itself lives in ``scripts/engines/`` -- a Spark job and a Flink SQL job,
both about twenty lines, both reading one topic and writing another.
"""

from __future__ import annotations

import time
import uuid

from .. import wire
from .base import AdapterUnavailable
from .kafka import KafkaSource


class PipelineSource(KafkaSource):
    """Kafka in, a stream engine, Kafka out."""

    name = "pipeline"
    engine = "pipeline"
    in_topic = "svprobe.in"
    out_topic = "svprobe.out"

    def __init__(self, address: str, **options):
        opts = dict(options)
        # The parent treats ``stream`` as "the topic to consume"; here that is the
        # downstream topic, and the upstream one is a separate option.
        opts.setdefault("stream", opts.get("out_topic") or self.out_topic)
        super().__init__(address, **opts)
        self.in_topic = opts.get("in_topic") or self.in_topic
        self.out_topic = self.topic
        # Pinned topics belong to the deployed job; the probe must not delete them.
        self._own_topic = False
        self.engine_ready_s = -1.0

    # -- consumer -----------------------------------------------------------
    def _new_consumer(self):
        from confluent_kafka import Consumer
        cfg = dict(self._CONSUMER_BASE)
        cfg["bootstrap.servers"] = self.address
        cfg["group.id"] = f"svprobe-{uuid.uuid4().hex[:12]}"
        # Not "earliest": the out topic already holds every earlier run's records,
        # and replaying them would make this run's staleness numbers meaningless.
        cfg["auto.offset.reset"] = "latest"
        return Consumer(cfg)

    # -- lifecycle ----------------------------------------------------------
    def open(self) -> None:
        try:
            from confluent_kafka import Producer
            from confluent_kafka.admin import AdminClient, NewTopic
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise AdapterUnavailable("pip install 'streamviz-probe[kafka]'") from exc

        admin = AdminClient({"bootstrap.servers": self.address})
        meta = admin.list_topics(timeout=15)
        rf = min(3, max(1, len(meta.brokers)))
        missing = [t for t in (self.in_topic, self.out_topic) if t not in meta.topics]
        if missing:
            fs = admin.create_topics([NewTopic(t, num_partitions=1, replication_factor=rf,
                                               config={"min.insync.replicas": "1"})
                                      for t in missing])
            for _, fut in fs.items():
                try:
                    fut.result(timeout=30)
                except Exception:  # somebody else created it
                    pass
        deadline = time.time() + 30
        while time.time() < deadline:
            md = admin.list_topics(timeout=5)
            ok = True
            for t in (self.in_topic, self.out_topic):
                tp = md.topics.get(t)
                if tp is None or tp.error is not None or not tp.partitions or \
                        any(p.leader == -1 for p in tp.partitions.values()):
                    ok = False
                    break
            if ok:
                break
            time.sleep(0.05)

        t_ready = time.time()
        for _ in range(3):
            self._consumer = self._new_consumer()
            self._consumer.subscribe([self.out_topic])
            if self._ready(8.0):
                self.open_ready_s = time.time() - t_ready
                break
            try:
                self._consumer.close()
            except Exception:
                pass
            self.open_ready_s = -1.0
        if self.open_ready_s < 0:
            raise RuntimeError(
                f"{self.engine}: consumer could not resolve a fetch position on "
                f"{self.out_topic}; refusing to report this run as system loss")

        self._producer = Producer({
            "bootstrap.servers": self.address, "linger.ms": 2,
            "batch.num.messages": 20000, "queue.buffering.max.messages": 2000000,
            "acks": "1", "compression.type": "none", "enable.idempotence": False,
        })
        self._producer.list_topics(self.in_topic, timeout=10)
        self._prime_fetch()

    def _prime_fetch(self, budget: float | None = None) -> None:
        """Wait until the deployed job carries one frame from in to out.

        This is the whole readiness proof for a pipeline: the topics can exist, the
        consumer can be assigned and the producer connected while the job is dead,
        retrying its checkpoint, or subscribed to a different topic name.  Without
        it a broken deployment would be recorded as a system that lost 100 % of the
        frames, which is the one failure mode a measuring tool must not have.
        """
        budget = budget or float(self.options.get("prime_budget_s", 60.0))
        sentinel = wire.warmup(time.time(), f"svprobe-{self.engine}-warmup".encode())
        t0 = time.time()
        attempt = 0
        while time.time() - t0 < budget:
            attempt += 1
            self._producer.produce(self.in_topic, value=sentinel, callback=self._on_delivery)
            self._producer.flush(5.0)
            while time.time() - t0 < budget:
                msg = self._consumer.poll(0.05)
                if msg is None or msg.error() is not None:
                    # Nothing pending: publish another probe frame and keep waiting.
                    if time.time() - t0 > 1.0 * attempt:
                        break
                    continue
                if msg.value() == sentinel:
                    self.engine_ready_s = round(time.time() - t0, 3)
                    self.warmup_s = self.engine_ready_s
                    return
        raise RuntimeError(
            f"{self.engine}: no frame crossed {self.in_topic} -> {self.out_topic} in "
            f"{budget:.0f}s ({attempt} probe frames sent). The job is not running or "
            f"is subscribed to different topics; refusing to report this as system loss")

    def publish(self, batch: list[bytes]) -> None:
        p = self._producer
        for raw in batch:
            while True:
                try:
                    p.produce(self.in_topic, value=raw, callback=self._on_delivery)
                    break
                except BufferError:
                    p.poll(0.05)
                except Exception:
                    self.produce_errors += 1
                    break
        p.poll(0)

    def close(self) -> None:
        # The topics stay: they belong to the job, not to this run.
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

    def stats(self) -> dict:
        out = super().stats()
        out.update({"engine": self.engine, "in_topic": self.in_topic,
                    "out_topic": self.out_topic,
                    "engine_ready_s": round(self.engine_ready_s, 3)})
        return out


class SparkSource(PipelineSource):
    name = "spark"
    engine = "spark"
    in_topic = "svprobe.spark.in"
    out_topic = "svprobe.spark.out"


class FlinkSource(PipelineSource):
    name = "flink"
    engine = "flink"
    in_topic = "svprobe.flink.in"
    out_topic = "svprobe.flink.out"
