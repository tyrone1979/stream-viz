"""E2: the burst/outage scenario at ten pre-registered seeds.

    python -m experiments.replay.run_e2

Repeats of the same seed are not independent workload samples. The generator
is deterministic given the seed; wall-clock timestamps still differ across
executions because the sender stamps packets when they are sent.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from experiments.replay.session import code_stamp, host_info, run_scenario, write_json  # noqa: E402

PLAN = json.loads((_ROOT / "experiments" / "replay" / "e2_seeds.json").read_text(encoding="utf-8"))
RAW = _ROOT / "measurements" / "ist" / "E2_burst_robustness" / "raw"
OUT = _ROOT / "measurements" / "ist" / "E2_burst_robustness"


def main() -> int:
    seeds = [int(s) for s in PLAN["seeds"]]
    policies = list(PLAN["policies"])
    repeats = int(PLAN["repeats_per_seed"])
    scenario = PLAN["scenario"]
    cells = [
        (seed, policy, rep)
        for seed in seeds
        for policy in policies
        for rep in range(1, repeats + 1)
    ]
    write_json(OUT / "metadata.json", {
        "experiment": "E2",
        "plan": PLAN,
        "planned_runs": len(cells),
        "workload_data_status": "synthetic",
        "commit": code_stamp(),
        "host": host_info(),
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
    })
    print(f"E2 planned runs: {len(cells)}", flush=True)
    port = 25000
    for index, (seed, policy, rep) in enumerate(cells, 1):
        path = RAW / f"seed{seed}_{policy}_rep{rep}.json"
        if path.is_file():
            print(f"[{index}/{len(cells)}] skip {path.name}", flush=True)
            port += 1
            continue
        print(f"[{index}/{len(cells)}] seed {seed} {policy} rep {rep}", flush=True)
        try:
            result = run_scenario(
                policy=policy,
                seed=seed,
                port=port,
                output_dir=OUT / "work" / path.stem,
                capacity=int(scenario["frame_capacity"]),
                refresh_hz=float(scenario["refresh_hz"]),
                duration_s=float(scenario["duration_s"]),
                base_rate_mbps=float(scenario["base_rate_mbps"]),
            )
        except Exception as exc:  # noqa: BLE001
            result = {"valid": False, "sender_error": f"{type(exc).__name__}: {exc}", "seed": seed, "policy": policy}
        result["repeat"] = rep
        result["workload"] = {"data_status": "synthetic"}
        result["commit"] = code_stamp()
        result["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
        write_json(path, result)
        port += 1
        if result.get("valid"):
            print(
                f"    stale p95 {result['latency']['staleness_p95_ms']} ms | "
                f"frame discards {result['discard']['frame_dropped']}",
                flush=True,
            )
        else:
            print(f"    INVALID {result.get('sender_error')}", flush=True)
    meta = json.loads((OUT / "metadata.json").read_text(encoding="utf-8"))
    meta["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    meta["raw_files"] = len(list(RAW.glob("*.json")))
    write_json(OUT / "metadata.json", meta)
    print(f"E2 raw files: {meta['raw_files']}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
