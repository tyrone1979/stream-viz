#!/usr/bin/env python3
"""A minimal Spark Structured Streaming job used as a system under test.

    kafka: svprobe.spark.in  ->  Spark (micro-batch)  ->  kafka: svprobe.spark.out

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
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", args.bootstrap)
              .option("subscribe", args.in_topic)
              .option("startingOffsets", "latest")
              .option("failOnDataLoss", "false")
              .option("maxOffsetsPerTrigger", "20000")
              .load())

    # value in, value out: the payload must arrive byte-identical, otherwise the
    # probe would be measuring the job's serialisation rather than its latency.
    frames = source.select(col("value"))

    query = (frames.writeStream.format("kafka")
             .option("kafka.bootstrap.servers", args.bootstrap)
             .option("topic", args.out_topic)
             .option("checkpointLocation", args.checkpoint)
             .trigger(processingTime=args.trigger)
             .start())

    print(f"spark pipeline {args.in_topic} -> {args.out_topic}, trigger {args.trigger}",
          flush=True)
    query.awaitTermination()


if __name__ == "__main__":
    main()
