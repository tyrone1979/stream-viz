#!/usr/bin/env bash
# Start / stop / inspect the Flink job that the probe measures.
#
#   ./flink_job.sh [start|stop|status]
#
# pyflink runs a mini cluster inside the process: no Flink distribution, no
# cluster to babysit -- the same shape as the Spark job next to it.
set -u

ROOT=/opt/suts
BOOTSTRAP=${BOOTSTRAP:-172.17.19.239:19092}
DIR=$(cd "$(dirname "$0")" && pwd)
JOB=$DIR/flink_job.py
PIDFILE=$ROOT/data/flink/job.pid
LOG=$ROOT/log/flink-pipeline.log
IN=svprobe.flink.in
OUT=svprobe.flink.out

start() {
  mkdir -p "$ROOT/data/flink" "$ROOT/log"
  python3 "$DIR/ensure_topics.py" "$BOOTSTRAP" "$IN" "$OUT"
  if [ -f "$PIDFILE" ] && kill -0 "$(cat "$PIDFILE")" 2>/dev/null; then
    echo "flink: already running ($(cat "$PIDFILE"))"; return 0
  fi
  nohup python3 "$JOB" --bootstrap "$BOOTSTRAP" --in "$IN" --out "$OUT" \
    > "$LOG" 2>&1 < /dev/null &
  echo $! > "$PIDFILE"
  echo "flink: job starting (pid $(cat "$PIDFILE")), log $LOG"
}

stop() {
  [ -f "$PIDFILE" ] && kill "$(cat "$PIDFILE")" 2>/dev/null
  pkill -f flink_job.py 2>/dev/null
  rm -f "$PIDFILE"
  echo "flink: stopped"
}

status() {
  if [ -f "$PIDFILE" ] && kill -0 "$(cat "$PIDFILE")" 2>/dev/null; then
    echo "flink: running (pid $(cat "$PIDFILE"))"
    grep -m1 'flink pipeline' "$LOG" || true
  else
    echo "flink: not running"
    tail -5 "$LOG" 2>/dev/null
  fi
}

case "${1:-status}" in
  start) start ;;
  stop) stop ;;
  status) status ;;
  *) echo "usage: $0 {start|stop|status}"; exit 2 ;;
esac
