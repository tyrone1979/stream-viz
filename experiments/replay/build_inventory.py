"""Write the archived-result inventory. Does not re-run anything.

    python -m experiments.replay.build_inventory
"""

from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

OUT = _ROOT / "research" / "ist_migration" / "baseline_inventory.csv"
COMMIT = "c97855ebe3597a4b2c483977fc4065645d66dc22"


def _rows() -> list[dict]:
    rows = []
    ablation = json.loads((_ROOT / "measurements" / "policy_ablation.json").read_text(encoding="utf-8"))
    workload = ablation["workload"]
    for index, run in enumerate(ablation["runs"], 1):
        rows.append({
            "experiment_id": f"ablation-{index:03d}",
            "workload": run["dataset"],
            "policy": run["policy"],
            "producer_rate_mbps": run["target_rate_mbps"],
            "consumer_budget_ms": run["consumer_delay_ms"],
            "fifo_capacity": run["frame_capacity"],
            "seed": "",
            "repetition": run["repeat_index"],
            "result_file": "measurements/policy_ablation.json",
            "conservation_status": "closed" if run["conservation"]["conservation_closed"] else "broken",
            "key_metrics": (
                f"staleness_p95_ms={run['latency']['staleness_p95_ms']};"
                f"frame_dropped={run['discard']['frame_dropped']};"
                f"dropped_age_p50_ms={run['discard']['dropped_age_ms_p50']}"
            ),
            "source_commit": COMMIT,
            "refresh_hz": workload.get("display_refresh_hz", ""),
        })
    scenario = json.loads((_ROOT / "measurements" / "extreme_scenario.json").read_text(encoding="utf-8"))
    for index, run in enumerate(scenario["runs"], 1):
        rows.append({
            "experiment_id": f"burst-{index:03d}",
            "workload": "synthetic-burst-outage",
            "policy": run["policy"],
            "producer_rate_mbps": scenario["scenario"]["base_rate_mbps"],
            "consumer_budget_ms": 0,
            "fifo_capacity": scenario["scenario"]["frame_capacity"],
            "seed": 11,
            "repetition": run.get("repeat_index", ""),
            "result_file": "measurements/extreme_scenario.json",
            "conservation_status": "closed" if run["conservation"]["conservation_closed"] else "broken",
            "key_metrics": (
                f"staleness_p95_ms={run['latency']['staleness_p95_ms']};"
                f"staleness_max_ms={run['latency']['staleness_max_ms']};"
                f"frame_dropped={run['discard']['frame_dropped']}"
            ),
            "source_commit": COMMIT,
            "refresh_hz": scenario["scenario"]["display_refresh_hz"],
        })
    return rows


def main() -> int:
    rows = _rows()
    OUT.parent.mkdir(parents=True, exist_ok=True)
    with OUT.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    print(f"wrote {len(rows)} rows to {OUT}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
