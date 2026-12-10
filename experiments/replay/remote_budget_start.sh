#!/bin/bash
set -euo pipefail
cd /home/zhaolei/stream-viz
mkdir -p measurements/ist
nohup bash /home/zhaolei/stream-viz/experiments/replay/remote_budget_rerun.sh > measurements/ist/budget_rerun.log 2>&1 &
echo $! > measurements/ist/budget_rerun.pid
echo STARTED
cat measurements/ist/budget_rerun.pid
