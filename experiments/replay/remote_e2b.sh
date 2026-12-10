#!/bin/bash
set -euo pipefail
cd /home/zhaolei/stream-viz
mkdir -p measurements/ist
# shellcheck disable=SC1091
source .venv/bin/activate
nohup python -m experiments.replay.run_e2b > measurements/ist/e2b.log 2>&1 &
echo $! > measurements/ist/e2b.pid
echo STARTED
cat measurements/ist/e2b.pid
