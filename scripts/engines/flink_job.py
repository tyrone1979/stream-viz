#!/usr/bin/env python3
"""A minimal Flink job used as a system under test.

    kafka: svprobe.flink.in  ->  Flink (Table API, raw format)  ->  kafka: svprobe.flink.out

The payload is not touched: the probe's frame enters one topic and leaves the
other, so what the sink ages is a record that survived a real streaming engine --
source operator, network shuffle, sink.  Raw format is what keeps it byte-exact;
any structured format would re-serialise the frame and the probe would be
measuring the format, not the engine.

Run it with scripts/engines/flink_job.sh (which puts the Kafka connector on the
classpath).
"""

from __future__ import annotations

import argparse

from pyflink.table import EnvironmentSettings, TableEnvironment


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="172.17.19.239:19092")
    ap.add_argument("--in", dest="in_topic", default="svprobe.flink.in")
    ap.add_argument("--out", dest="out_topic", default="svprobe.flink.out")
    ap.add_argument("--jar", default="/opt/suts/jars/flink-sql-connector-kafka-3.4.0-1.20.jar")
    ap.add_argument("--parallelism", default="2")
    ap.add_argument("--group", default="svprobe-flink-job")
    args = ap.parse_args()

    settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(settings)
    cfg = t_env.get_config().get_configuration()
    cfg.set_string("pipeline.jars", f"file://{args.jar}")
    cfg.set_string("parallelism.default", args.parallelism)
    cfg.set_string("execution.checkpointing.interval", "10s")
    cfg.set_string("table.exec.source.idle-timeout", "5s")

    t_env.execute_sql(f"""
        CREATE TABLE src (
            `value` BYTES
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{args.in_topic}',
            'properties.bootstrap.servers' = '{args.bootstrap}',
            'properties.group.id' = '{args.group}',
            'scan.startup.mode' = 'latest-offset',
            'format' = 'raw'
        )
    """)
    t_env.execute_sql(f"""
        CREATE TABLE dst (
            `value` BYTES
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{args.out_topic}',
            'properties.bootstrap.servers' = '{args.bootstrap}',
            'format' = 'raw',
            'sink.partitioner' = 'fixed'
        )
    """)
    print(f"flink pipeline {args.in_topic} -> {args.out_topic}", flush=True)
    t_env.execute_sql("INSERT INTO dst SELECT `value` FROM src").wait()


if __name__ == "__main__":
    main()
