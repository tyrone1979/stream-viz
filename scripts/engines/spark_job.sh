#!/usr/bin/env bash
# Start / stop / inspect the Spark Structured Streaming job that the probe
# measures.  Runs on the probe host (Spark + probe co-located, Kafka remote).
#
#   ./spark_job.sh [start|stop|status]
set -u

ROOT=/opt/suts
BOOTSTRAP=${BOOTSTRAP:-172.17.19.239:19092}
JARS=$ROOT/jars
DIR=$(cd "$(dirname "$0")" && pwd)
JOB=$DIR/spark_pipeline.py
PIDFILE=$ROOT/data/spark/job.pid
LOG=$ROOT/log/spark-pipeline.log
IN=svprobe.spark.in
OUT=svprobe.spark.out

start() {
  mkdir -p "$ROOT/data/spark" "$ROOT/log"
  python3 "$DIR/ensure_topics.py" "$BOOTSTRAP" "$IN" "$OUT"
  if [ -f "$PIDFILE" ] && kill -0 "$(cat "$PIDFILE")" 2>/dev/null; then
    echo "spark: already running ($(cat "$PIDFILE"))"; return 0
  fi
  nohup /usr/local/bin/spark-submit --master 'local[2]' \
    --jars "$JARS/spark-sql-kafka-0-10_2.12-3.5.3.jar,$JARS/spark-token-provider-kafka-0-10_2.12-3.5.3.jar,$JARS/kafka-clients-3.4.1.jar,$JARS/commons-pool2-2.11.1.jar" \
    --conf spark.driver.memory=1g \
    --conf spark.sql.streaming.metricsEnabled=false \
    --conf spark.ui.enabled=false \
    "$JOB" --bootstrap "$BOOTSTRAP" --in "$IN" --out "$OUT" \
    --checkpoint "$ROOT/data/spark/checkpoint" \
    > "$LOG" 2>&1 < /dev/null &
  echo $! > "$PIDFILE"
  echo "spark: job starting (pid $(cat "$PIDFILE")), log $LOG"
}

stop() {
  [ -f "$PIDFILE" ] && kill "$(cat "$PIDFILE")" 2>/dev/null
  pkill -f svprobe-pipeline 2>/dev/null
  rm -f "$PIDFILE"
  echo "spark: stopped"
}

status() {
  if [ -f "$PIDFILE" ] && kill -0 "$(cat "$PIDFILE")" 2>/dev/null; then
    echo "spark: running (pid $(cat "$PIDFILE"))"
    grep -m1 'spark pipeline' "$LOG" || true
  else
    echo "spark: not running"
    tail -5 "$LOG" 2>/dev/null
  fi
}

case "${1:-status}" in
  start) start ;;
  stop) stop ;;
  status) status ;;
  *) echo "usage: $0 {start|stop|status}"; exit 2 ;;
esac
