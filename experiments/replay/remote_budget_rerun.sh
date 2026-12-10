#!/bin/bash
set -euo pipefail
cd /home/zhaolei/stream-viz
# shellcheck disable=SC1091
source .venv/bin/activate
mkdir -p measurements/ist output
python - << 'PY'
import json, platform, sys
print(platform.node(), platform.python_version(), platform.platform(), flush=True)
json.dump({
    "hostname": platform.node(),
    "python": platform.python_version(),
    "platform": platform.platform(),
}, open("output/ist_rerun_host.json", "w"), indent=2)
print("python", sys.executable, flush=True)
PY
python examples/run_policy_ablation.py \
  --dataset all \
  --policies drop_oldest,drop_newest,block,unbounded \
  --rates 8 \
  --consumer-delays 20,40,80 \
  --repeat 3 \
  --packets 3000 \
  --capacity 8 \
  --refresh-hz 50 \
  --output output/ist_budget_rerun
python examples/run_extreme_scenario.py \
  --policies drop_oldest,drop_newest,block,unbounded \
  --capacity 16 \
  --duration 12 \
  --rate 3 \
  --sensors 6 \
  --repeat 3 \
  --output output/ist_burst_rerun
echo RERUN_DONE
