# Deploying the engine jobs

The brokers the probe measures need nothing from you: point `--address` at them and a
run creates and deletes its own topic. The two stream-processing engines are the
exception. Their consumer is **wired at deployment** — a job subscribes to a topic
name when it starts — so the probe cannot create a per-run topic and cannot start the
job itself. You deploy the job once, keep it up, and every run then measures the whole
path:

```
svprobe --publish--> [ in topic ] --job--> [ out topic ] --consume--> svprobe
```

This document is what to install, what to start, and what goes wrong. It assumes the
Kafka cluster the other adapters already use; both engines read from it and write back
to it.

## 1. What the jobs are

| engine | `--sut` | job | topics (default) | how it moves a frame |
|---|---|---|---|---|
| Spark Structured Streaming | `spark` | `scripts/engines/spark_pipeline.py` | `svprobe.spark.in` → `svprobe.spark.out` | one column, `select(value)`, micro-batch every 200 ms |
| Flink (Table API) | `flink` | `scripts/engines/flink_job.py` | `svprobe.flink.in` → `svprobe.flink.out` | `INSERT INTO dst SELECT value FROM src`, record at a time |

Both jobs do nothing to the payload: the probe's frame goes in one side and out the
other, so the age the sink reports is the age of a record that survived a real engine —
source, planner, trigger, sink. That is the number a dashboard owner has when the
dashboard is fed by a pipeline rather than by a broker directly.

Both jobs leave the frame byte-identical. Spark does it with `select(col("value"))`,
Flink with the `raw` format; anything structured would re-serialise the frame and the
probe would be measuring the format instead of the engine.

## 2. Installing

**Spark.** `pip install pyspark==3.5.3` (a 317 MB download; on a slow link fetch the
sdist once and install the file). Put the Kafka connector on the classpath:

| jar | why |
|---|---|
| `spark-sql-kafka-0-10_2.12-3.5.3.jar` | the Kafka source and sink |
| `spark-token-provider-kafka-0-10_2.12-3.5.3.jar` | pulled in by the above |
| `kafka-clients-3.4.1.jar` | the client the connector wraps |
| `commons-pool2-2.11.1.jar` | **not** bundled, and every batch dies on `ClassNotFoundException: GenericKeyedObjectPoolConfig` without it |

**Flink.** `pip install apache-flink==1.20.6` pulls the Python API, a mini cluster and
`apache-beam`; no Flink distribution is needed. One connector jar:
`flink-sql-connector-kafka-3.4.0-1.20.jar`.

Java 17 works for both (Spark 3.5 and Flink 1.20). A probe host with 15 GB and 4 vCPU
runs both jobs and the probe; only one of them is under load at a time.

## 3. Starting

```bash
# Spark: 8 GB of JVM for a local[2] job is plenty; driver memory is set in the script
scripts/engines/spark_job.sh start     # status | stop

# Flink: the mini cluster lives inside the process
scripts/engines/flink_job.sh start
```

Both scripts create the two topics if they are missing (`ensure_topics.py`) and write
a pidfile and a log under `/opt/suts/{data,log}`. `status` prints the job's first log
line, which is the cheapest proof that it came up subscribed to the right topics.

Start the jobs **before** the campaign, and leave them running: a job start costs 20–40
s, and a run is 8 s, so starting a job per run would measure the job start.

## 4. Measuring

```bash
svprobe run --sut spark --address 10.0.0.5:19092 --rate 200 --duration 6 \
            --capacity 8 --policy drop_oldest \
            --sla-p95-ms 300 --sla-p99-ms 500 --recovery-budget 5
```

Two things differ from a broker run:

* `open()` waits for one frame to cross the job and come back (`engine_ready_s`,
  `warmup_s`), and **raises** if it does not — a dead job is a probe error, not a
  system that lost every frame. Allow `prime_budget_s=120` for a cold job.
* `close()` leaves the topics alone: the job owns them.

## 5. The budget is part of the claim

A broker answers in single-digit milliseconds because it moves bytes and returns. An
engine also schedules: Spark's floor is its trigger interval, so a 200 ms trigger
cannot produce a 50 ms p95, and judging it against a broker's budget says nothing
except that the trigger is 200 ms. Declare the budget per system:

```json
{"name": "spark", "label": "spark", "address": "10.0.0.5:19092",
 "sla": {"p95_staleness_ms": 300.0, "p99_latency_ms": 500.0, "recovery_budget_s": 5.0}}
```

Measured on the same 200 ms trigger, same offered rate: Flink p95 14–21 ms (it meets
the broker's budget), Spark p95 204–225 ms with 71–73 % of the frames discarded by a
buffer of eight under the discarding policies — the same engine discards nothing with
the capped policy. Both numbers are real; only the pair tells you what an operator
would see.

## 6. What bites

| symptom | cause |
|---|---|
| every batch fails with `ClassNotFoundException: …GenericKeyedObjectPoolConfig` | `commons-pool2` missing from `--jars` |
| the job is up, the run reports no frame for 90 s | wrong topic names, or the job subscribed before the topics existed and cached an empty route |
| one extra delivery of the very first frame, `system_loss = -1` | the warm-up frame counted as a sample: it must travel on `wire.WARMUP_CHANNEL` |
| Spark duplicates a frame occasionally at high rates | its Kafka sink is at-least-once; the `ordering` check reports it, which is the system's semantics, not a probe fault |
| Flink job starts then exits | `raw` format on the sink needs `sink.partitioner` (`fixed` here); a missing connector jar fails the same way |
| p95 looks like a multiple of a round number | the trigger interval, not the network |
