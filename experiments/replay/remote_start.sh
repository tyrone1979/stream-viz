#!/bin/bash
set -euo pipefail
cd /home/zhaolei/stream-viz
source .venv/bin/activate
python tools/fetch_dataset.py
export PYTHONUNBUFFERED=1
python -m experiments.replay.build_inventory
python -m experiments.replay.run_e4
python -m experiments.replay.run_baseline_check
python -m experiments.replay.run_e1
python -m experiments.replay.run_e2
python -m experiments.replay.run_e3
python -m experiments.replay.analyze
