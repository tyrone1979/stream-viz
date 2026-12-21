"""svprobe run, plus two hooks for the fault and lag campaigns (runs on the probe host).

* Prints ``LOAD_START <epoch> <topic> <leader_port>`` the moment offered load
  begins, so an orchestrator can inject a fault at a known point of the window.
* With ``--lag``, samples Kafka consumer lag (high watermark minus committed
  offset of the probe's consumer group) every 0.25 s, the quantity that
  Burrow-style and Prometheus-exporter monitors alert on, and stores the series
  in the record under ``lag``.

Usage: python3 faultrun.py [--lag] <svprobe run arguments...>
"""
from __future__ import annotations

import sys
import threading
import time
import uuid

from streamviz_probe import cli, runner
from streamviz_probe.adapters import kafka as kafka_mod
from streamviz_probe.loadgen import LoadGenerator

WANT_LAG = "--lag" in sys.argv
if WANT_LAG:
    sys.argv.remove("--lag")

STATE: dict = {"lag": [], "load_start": None, "leader_port": None, "group": None}
_stop = threading.Event()


def _new_consumer(self):
    from confluent_kafka import Consumer
    cfg = dict(self._CONSUMER_BASE)
    cfg["bootstrap.servers"] = self.address
    cfg["group.id"] = f"svprobe-{uuid.uuid4().hex[:12]}"
    STATE["group"] = cfg["group.id"]
    return Consumer(cfg)


kafka_mod.KafkaSource._new_consumer = _new_consumer


def _leader_port(src) -> int | None:
    try:
        from confluent_kafka.admin import AdminClient
        md = AdminClient({"bootstrap.servers": src.address}).list_topics(src.topic, timeout=5)
        leader = md.topics[src.topic].partitions[0].leader
        return md.brokers[leader].port
    except Exception:
        return None


def _sample_lag(src) -> None:
    from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition
    from confluent_kafka.admin import AdminClient
    admin = AdminClient({"bootstrap.servers": src.address})
    wm = Consumer({"bootstrap.servers": src.address, "group.id": f"svlag-{uuid.uuid4().hex[:8]}",
                   "enable.auto.commit": False})
    tp = TopicPartition(src.topic, 0)
    while not _stop.is_set():
        t = time.time()
        try:
            _, high = wm.get_watermark_offsets(tp, timeout=2, cached=False)
            fut = admin.list_consumer_group_offsets(
                [ConsumerGroupTopicPartitions(STATE["group"], [TopicPartition(src.topic, 0)])])
            res = list(fut.values())[0].result(timeout=2)
            committed = res.topic_partitions[0].offset
            committed = committed if committed >= 0 else 0
            STATE["lag"].append([round(t, 4), high, committed, max(0, high - committed)])
        except Exception as exc:
            STATE["lag"].append([round(t, 4), None, None, f"{type(exc).__name__}"])
        _stop.wait(max(0.0, 0.25 - (time.time() - t)))
    wm.close()


_orig_load_run = LoadGenerator.run


def _load_run(self, stop_flag=None):
    src = self.source
    STATE["load_start"] = time.time()
    topic = getattr(src, "topic", "-")
    if isinstance(src, kafka_mod.KafkaSource):
        STATE["leader_port"] = _leader_port(src)
        if WANT_LAG and STATE["group"]:
            threading.Thread(target=_sample_lag, args=(src,), daemon=True).start()
    print(f"LOAD_START {STATE['load_start']:.6f} {topic} {STATE['leader_port']}", flush=True)
    return _orig_load_run(self, stop_flag)


LoadGenerator.run = _load_run
_orig_run = runner.run


def _run(spec, adapter_options=None, settle_s=1.5):
    record = _orig_run(spec, adapter_options=adapter_options, settle_s=settle_s)
    _stop.set()
    record["revision"] = {"load_start": STATE["load_start"], "leader_port": STATE["leader_port"],
                          "group": STATE["group"], "lag": STATE["lag"]}
    return record


cli.run = _run

if __name__ == "__main__":
    sys.exit(cli.main(["run", *sys.argv[1:]]))
