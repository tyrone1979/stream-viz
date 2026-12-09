#!/bin/bash
set -euo pipefail
cd /home/zhaolei/stream-viz
source .venv/bin/activate
python tools/fetch_dataset.py
export PYTHONUNBUFFERED=1
python -m experiments.ist.build_inventory
python -m experiments.ist.run_e4
python -m experiments.ist.run_baseline_check
python -m experiments.ist.run_e1
python -m experiments.ist.run_e2
python -m experiments.ist.run_e3
python -m experiments.ist.analyze
