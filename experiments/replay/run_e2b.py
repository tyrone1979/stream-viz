"""E2-B: three burst profiles, one seed.

The seed is 11, the original scenario seed. Only burst duration and outage
change. B2 is the E2 schedule (0.90 s burst, 0.40 s outage). Cycle, gain,
channel count, rate, capacity, and duration stay at the E2 values.

    python -m experiments.replay.run_e2b
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from experiments.replay.session import code_stamp, host_info, run_scenario, write_json  # noqa: E402

PROFILES = (
    ("B1", 0.45, 0.20),
    ("B2", 0.90, 0.40),
    ("B3", 1.80, 0.80),
)
POLICIES = ("drop_oldest", "drop_newest", "block", "unbounded")
REPEATS = 3
SEED = 11
RAW = _ROOT / "measurements" / "ist" / "E2B_burst_profiles" / "raw"
OUT = _ROOT / "measurements" / "ist" / "E2B_burst_profiles"


def main() -> int:
    cells = [
        (name, burst_s, outage_s, policy, rep)
        for name, burst_s, outage_s in PROFILES
        for policy in POLICIES
        for rep in range(1, REPEATS + 1)
    ]
    RAW.mkdir(parents=True, exist_ok=True)
    write_json(OUT / "metadata.json", {
        "experiment": "E2-B",
        "seed": SEED,
        "profiles": [
            {"name": name, "burst_s": burst_s, "outage_s": outage_s}
            for name, burst_s, outage_s in PROFILES
        ],
        "fixed": {
            "cycle_s": 3.0,
            "burst_gain": 3.0,
            "n_sensors": 6,
            "base_rate_mbps": 3.0,
            "frame_capacity": 16,
            "refresh_hz": 20.0,
            "duration_s": 12.0,
        },
        "planned_runs": len(cells),
        "workload_data_status": "synthetic",
        "commit": code_stamp(),
        "host": host_info(),
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
    })
    print(f"E2-B planned runs: {len(cells)}", flush=True)
    port = 26000
    for index, (name, burst_s, outage_s, policy, rep) in enumerate(cells, 1):
        path = RAW / f"{name}_{policy}_rep{rep}.json"
        if path.is_file():
            print(f"[{index}/{len(cells)}] skip {path.name}", flush=True)
            port += 1
            continue
        print(
            f"[{index}/{len(cells)}] {name} burst {burst_s:.2f} outage {outage_s:.2f} "
            f"{policy} rep {rep}",
            flush=True,
        )
        try:
            result = run_scenario(
                policy=policy,
                seed=SEED,
                port=port,
                output_dir=OUT / "work" / path.stem,
                burst_s=burst_s,
                outage_s=outage_s,
            )
        except Exception as exc:  # noqa: BLE001
            result = {"valid": False, "sender_error": f"{type(exc).__name__}: {exc}"}
        result.update({
            "experiment": "E2-B",
            "profile": name,
            "repeat": rep,
            "commit": code_stamp(),
            "finished_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "workload": {"data_status": "synthetic"},
        })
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
    print("E2-B done", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
