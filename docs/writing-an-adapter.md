# Writing an adapter

An adapter is the only protocol-specific part of the probe: everything that makes
measurements comparable — the wire format, the timestamping, the accounting, the
checks — lives above it. That is why adding a system is a small, bounded job:
**one class, five methods, sixty to a hundred lines**, and no change anywhere else.

This document is the recipe, the pitfalls that cost time in practice, and the three
runs that tell you whether the adapter is right before you blame the system.

## 1. The interface

```python
from .base import AdapterUnavailable, OnSample, Source

class MySource(Source):
    name = "mysystem"                        # used by --sut
    requires = ("mysystem_client",)          # pip package that provides the client

    def open(self) -> None: ...              # connect, create the namespace, prove it works
    def publish(self, batch: list[bytes]) -> None: ...
    def start_consume(self, on_sample: OnSample) -> None: ...
    def flush(self) -> None: ...             # optional: release what the client still holds
    def close(self) -> None: ...             # stop consuming, flush, release, clean up
    def stats(self) -> dict: ...             # optional: the system's own counters
```

### What each method must be true of

| method | called | must be true on return |
|---|---|---|
| `open()` | once, before anything else | the namespace exists, a leader/route is known, **and one frame has already travelled the whole path and come back** |
| `publish(batch)` | by the load generator, in a tight loop | the frames are handed to the client; the call does not wait for the system |
| `start_consume(cb)` | once, right after the sink starts | a thread (or callback) delivers every frame to `cb(raw, t_consume)` as the client hands it over |
| `flush()` | after the load ends, before settling | nothing that the adapter itself buffered is left behind |
| `close()` | before the sink stops | consuming has stopped, buffers are flushed, connections and namespaces are released |

`on_sample(raw, t_consume)` takes the bytes **exactly as published** and the probe
host's clock at hand-over. Do not decode, re-encode, reorder or batch on your side:
every millisecond you add there is attributed to the system.

Register the class in `adapters/__init__.py` (`_REGISTRY`) and add the extra to
`pyproject.toml`. From then on `--sut mysystem` works with campaigns, mutants,
reports, the web UI and the JSON records without further change.

## 2. The five rules

**1. Namespace every run.** A topic, stream, queue or key per run, deleted
afterwards: `my.sv.<uuid4().hex[:8]>`. If runs share one, a new consumer group
replays the previous run's history and the loss accounting silently becomes
fiction. The one exception is a system whose consumer is *wired at deployment*
(a streaming engine job, section 5): then the topics are pinned, the consumer must
start at the **end** of the topic rather than the beginning, and the campaign says
so.

**2. `open()` is finished only when a frame has made the round trip.** This is the
rule that separates an adapter that measures the system from one that measures its
own start-up. Assignment is not readiness; a subscription is not a subscription
until the SUBACK; a queue declaration does not prove the broker will route to it.
The recipe:

```python
def _prime_fetch(self, budget=10.0):
    sentinel = wire.warmup(time.time())          # channel 0xFFFFFFFF
    t0 = time.time()
    while time.time() - t0 < budget:
        self._send(sentinel)                     # the same path publish() uses
        if self._drain(sentinel, timeout=1.0):   # the same path start_consume() uses
            self.warmup_s = round(time.time() - t0, 3)
            return
    raise RuntimeError(f"{self.name}: no frame came back; refusing to report "
                       f"this run as system loss")
```

Two details matter. The frame is **throwaway** — it is never counted, so the
accounting stays closed. It travels on a **reserved channel** (`wire.WARMUP_CHANNEL`)
which the sink drops: an engine whose sink is at-least-once can deliver the warm-up
frame twice, and if that frame looked like sample 0 the run would report a duplicate
the system never made. And if the frame never comes back, `open()` **raises**: a run
that cannot prove the path works must not end as "the system lost 100 % of the
frames". That failure mode is the one a measuring tool cannot have.

**3. Never block the publisher on the system's own backpressure.** `publish()` is
called from the load generator and returns quickly; use the client's buffer and let
`flush()` handle the tail. A `send_sync` per frame makes the adapter the bottleneck
and the campaign records the *achieved* rate for exactly this reason.

**4. Do not read client state from another thread.** Several clients deadlock when
their state is read from a thread other than the one polling (Kafka's
`assignment()`/`committed()`, RabbitMQ's channel objects, paho's socket). Keep
plain Python counters for `stats()` and touch the client only from its own thread.

**5. `close()` runs before the sink stops.** The runner closes the adapter first so
that anything still in the client can land while the sink is still listening —
otherwise the tail is recorded as system loss. Flush there, never in a destructor.

## 3. Step by step

1. **Survey the protocol.** Answer three questions before writing code: what is the
   unit of isolation (topic / queue / subject / key / prefix); what does the client
   guarantee on delivery (push, long-poll pull, ack window); and what does the
   client do when it is slow (buffer, block, drop, disconnect).
2. **Copy the nearest adapter.** `redis_.py` for a pull loop, `mqtt.py` for a
   callback-driven client, `pipeline.py` for a system whose consumer is fixed at
   deployment, `KafkaSource` when the client has both a producer buffer and a
   poll loop.
3. **Write `open()` with the prime fetch in it.** Nothing else in `open()` matters
   if the prime is missing or dishonest.
4. **Write `publish()` and `start_consume()` against the *same* two paths the prime
   used.** If the prime publishes through a different object than `publish()`, it
   proves nothing.
5. **Wire it up:** `_REGISTRY` in `adapters/__init__.py`, an extra in
   `pyproject.toml`, an address default in `web.py` (`DEFAULT_ADDRESS`).
6. **Run the test triangle** (section 4) against a live system.
7. **Record the configuration** the numbers depend on — broker version, and the
   limits you did *not* change — in the campaign comment or the report. A number
   without its configuration is not a measurement.

## 4. The test triangle

```bash
# 1. healthy: must PASS, system_loss 0, conservation closes
svprobe run --sut mysystem --address host:port --rate 200 --duration 6 --capacity 8

# 2. planted fault: must FAIL exactly one property, no_system_loss
svprobe run --sut mysystem --address host:port --rate 200 --duration 4 \
            --mutant silent_drop

# 3. overload: must stay quiet (enforce_sla off) and lose nothing silently
svprobe run --sut mysystem --address host:port --rate 1600 --duration 6 \
            --capacity 8 --policy block --no-sla
```

Read the failures carefully:

* run 1 fails → the adapter is wrong before the system is interesting;
* run 2 passes → the accounting is wrong (the mutant is downstream of the sink);
* run 3 reports `system_loss` on a system that promises at-least-once → either the
  adapter acknowledges before the frame is in hand, or the prime was dishonest;
* `conservation` fails in any of them → do not look at the system at all, the
  probe's own counters disagree.

## 5. The ten adapters as worked examples

| system | isolation unit | delivery | readiness proof | the thing that bites |
|---|---|---|---|---|
| Kafka | topic per run, 1 partition | client buffer + poll loop | leader visible *and* watermark resolvable, then sentinel | created topic not in metadata yet → `UNKNOWN_TOPIC_OR_PARTITION`, then minutes of back-off |
| NATS JetStream | subject per run | push callback | stream exists, sentinel | `task.cancel()` on close prints a traceback that looks like system loss |
| NATS core | subject | fire and forget | sentinel | at-most-once: run with `expect_no_system_loss: false` |
| Redis Streams | stream key per run | `XREAD BLOCK` from last id | sentinel | reading from `0-0` replays history; a pipeline is needed to stay off the round trip |
| etcd v3 | key prefix per run | gRPC watch | watch established, sentinel | the HTTP/JSON gateway's watch goes silent after ~86 events |
| AMQP (RabbitMQ) | queue per run | broker push, `basic_consume` | declare + sentinel through `basic_get` | one `BlockingConnection` on two threads; publish and consume need separate connections |
| MQTT | topic per run | broker push via callback | sentinel **after** SUBACK | `subscribe()` returns before the SUBACK; frames published in between are simply not delivered |
| RocketMQ | topic + group per run | broker long-poll push | sentinel **after** the producer has created the topic | the binding's body is a C string (see below); a consumer that subscribes before the topic exists gets no route for 30 s |
| Spark (Structured Streaming) | pinned in/out topics, job deployed once | micro-batch, at-least-once sink | a frame must cross the job and come back | `kafka-clients` needs `commons-pool2` next to it, or every batch dies on `ClassNotFoundException` |
| Flink (Table API, raw format) | same pinned in/out topics | record-at-a-time | same round trip | `raw` format on the sink requires `sink.partitioner`; any structured format re-serialises the frame |

Two of these are worth spelling out because they are the general case.

**Push-based clients (MQTT, AMQP, RocketMQ).** The client owns a callback thread;
the adapter keeps a `deque` of `(raw, t_consume)` filled in the callback and a small
thread that drains it into `on_sample`. Timestamp **in the callback**, not in the
drain loop — otherwise the probe's own hand-off delay lands in the staleness
number. The drain loop exists only so that `on_sample` (which may block on a full
sink) never runs on the client's thread.

**Deployment-wired consumers (Spark, Flink).** The job subscribes by topic name at
start-up, so the topics cannot be per-run and cannot be created by the probe at
`open()`. Consequences: pin the topics (`svprobe.spark.in/out`), start the consumer
at `latest` so an earlier run is not replayed, never delete the topics in
`close()`, and let the prime fetch wait long enough for the engine's first
micro-batch (60 s covers a cold job). The adapter measures the *pipeline*, and the
report says so: the number is "age of the newest record that survived the engine".

The two engines also differ in a way that shows up in the numbers, not the code:
Flink is record-at-a-time and lands at the latency of the broker that carries it;
Spark is a micro-batch engine whose floor is its trigger interval, so its run
carries a **per-system SLA** in the campaign (`sut.sla`) instead of the broker's
50 ms. Declaring the budget per system is the honest option; tuning the trigger
until the number looks like a broker's would be measuring the tuning.

**A binding that treats the body as a C string (RocketMQ).** `rocketmq-python`
passes the payload to `librocketmq` as a NUL-terminated string: a body whose first
byte is 0 is rejected as empty, and `ab\x00cd` arrives as `ab`. Probe frames are
binary and start with an eight-byte counter, so the adapter base64-encodes on
publish and decodes on receive, and counts a decode failure instead of guessing.
Two consequences: the published body is ~4/3 the frame size (a limit worth stating
in the report), and the topic has to be created by an acknowledged send *before*
the consumer subscribes — a consumer that subscribes to a topic the broker does not
have yet receives no route and refreshes on a 30 s timer, which a 6 s run never
sees.

## 6. Checklist

- [ ] `open()` raises if the round trip does not happen inside the budget.
- [ ] Nothing published before the prime is counted; nothing after the prime is
      discarded.
- [ ] `publish()` never calls a synchronous send in a loop over one frame.
- [ ] The consume path timestamps in the client's callback, then hands off.
- [ ] `stats()` reads only Python counters or an independent, thread-safe query.
- [ ] `close()` stops consuming, flushes, releases, and deletes the namespace (or
      documents why it must not).
- [ ] The campaign records the broker version and any limit you did not change.
- [ ] The test triangle was run, and the third run's `system_loss` is explainable.

## 7. Symptom → cause

| symptom | almost always |
|---|---|
| the first 1–3 % of frames carry a 0.3–0.8 s latency spike | prime fetch missing, or it published through a different path than `publish()` |
| `system_loss` on a healthy system, at the very start | subscription/assignment not established before the load; the frames were never sent to this consumer |
| `system_loss` on a healthy system, at the end | `close()` before the client flushed, or the adapter stopped consuming too early |
| `conservation` fails | the adapter dropped or duplicated a frame after `on_sample`, e.g. filtered a "warm-up" frame by size and swallowed a real one |
| staleness looks like a multiple of a round number (50, 100, 200 ms) | an engine's trigger interval, not the system's latency |
| every frame arrives truncated at the first 0x00 byte, or the first frame is rejected as empty | the client passes the body as a C string (RocketMQ): wrap in base64 and count decode failures |
| a run reports exactly one duplicate and `system_loss` = −1 | the warm-up frame was counted as a sample: move it to `wire.WARMUP_CHANNEL` |
| every batch fails with `ClassNotFoundException` in an engine job | the Kafka client jar brought a dependency with it (`commons-pool2`) that the engine classpath does not have |
| everything passes and p95 is suspiciously flat | the sink is the bottleneck, not the system: re-run with a larger capacity to see the system's own floor |
