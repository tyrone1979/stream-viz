#!/usr/bin/env python3
"""A minimal Spark Structured Streaming job used as a system under test.

    kafka: svprobe.spark.in  ->  Spark  ->  kafka: svprobe.spark.out

It does nothing to the payload: the probe's frame goes in one side and out the
other, so the age the sink reports is the age of a record that survived a real
engine -- source, planner, micro-batch trigger, sink.  That is the number a
dashboard owner has when the dashboard is fed by a pipeline rather than by a
broker directly.

Run it with scripts/engines/start_spark_pipeline.sh (which sets the classpath).

Options: --bootstrap host:port --in topic --out topic --trigger 200
"""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.streaming import StreamingQueryListener


class BatchLog(StreamingQueryListener):
    """One line per micro-batch, so a run can be checked against the trigger."""

    def onQueryStarted(self, event) -> None:
        print(f"spark query started {event.id}", flush=True)

    def onQueryProgress(self, event) -> None:
        progress = event.progress
        duration = progress.durationMs
        if isinstance(duration, dict):
            trigger_ms = duration.get("triggerExecution", duration.get("addBatch"))
            parts = " ".join(f"{key}={value}" for key, value in duration.items())
        else:
            trigger_ms = duration
            parts = ""
        print(
            f"spark batch id={progress.batchId} rows={progress.numInputRows} "
            f"trigger_ms={trigger_ms} input_rps={progress.inputRowsPerSecond:.1f} "
            f"processed_rps={progress.processedRowsPerSecond:.1f} {parts}",
            flush=True,
        )

    def onQueryTerminated(self, event) -> None:
        print(f"spark query terminated {event.id}", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="172.17.19.239:19092")
    ap.add_argument("--in", dest="in_topic", default="svprobe.spark.in")
    ap.add_argument("--out", dest="out_topic", default="svprobe.spark.out")
    ap.add_argument("--trigger", default="200 milliseconds")
    ap.add_argument("--checkpoint", default="/opt/suts/data/spark/checkpoint")
    args = ap.parse_args()

    spark = (SparkSession.builder
             .appName("svprobe-pipeline")
             .config("spark.sql.shuffle.partitions", "1")
             .config("spark.default.parallelism", "1")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(BatchLog())

    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", args.bootstrap)
              .option("subscribe", args.in_topic)
              .option("startingOffsets", "latest")
              .option("failOnDataLoss", "false")
              .option("maxOffsetsPerTrigger", "20000")
              # Kafka's default fetch wait is 500 ms. A fetch that starts while
              # the topic is quiet then holds the next record until that wait
              # expires or a later record fills it, which adds about one
              # inter-arrival of delay. 1 ms keeps the continuous reader from
              # sitting on a record that has already arrived.
              .option("kafka.fetch.max.wait.ms", "1")
              .load())

    # value in, value out: the payload must arrive byte-identical, otherwise the
    # probe would be measuring the job's serialisation rather than its latency.
    frames = source.select(col("value"))

    writer = (frames.writeStream.format("kafka")
              .option("kafka.bootstrap.servers", args.bootstrap)
              .option("topic", args.out_topic)
              .option("checkpointLocation", args.checkpoint))
    # "continuous 1 second" selects the experimental continuous engine.
    # Any other value is a micro-batch processing-time trigger.
    if args.trigger.startswith("continuous"):
        interval = args.trigger[len("continuous"):].strip() or "1 second"
        writer = writer.trigger(continuous=interval)
    else:
        writer = writer.trigger(processingTime=args.trigger)
    query = writer.start()

    print(f"spark pipeline {args.in_topic} -> {args.out_topic}, trigger {args.trigger}",
          flush=True)
    query.awaitTermination()


if __name__ == "__main__":
    main()
