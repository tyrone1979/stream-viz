#!/bin/bash
set -euo pipefail
cd /home/zhaolei/stream-viz
mkdir -p measurements/ist/E5_domains/dell_sleep
nohup .venv/bin/python -u -m experiments.replay.run_domains \
  --phase short \
  --only mitdb,gwosc \
  --dest measurements/ist/E5_domains/dell_sleep \
  --port 28000 \
  > measurements/ist/E5_domains/dell_sleep/run.log 2>&1 &
echo $! > measurements/ist/E5_domains/dell_sleep/run.pid
echo STARTED
