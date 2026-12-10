"""E1-B: fixed absolute arrival rate, three frame-FIFO capacities.

The rate is exactly the E1 cell with offered-load ratio 2 and capacity 8.
Capacities 16 and 32 therefore see a lower ratio, because service rate
scales with capacity. Completed raw files are skipped.

    python -m experiments.replay.run_e1b
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from experiments.replay.load_ratio import (  # noqa: E402
    offered_load_ratio,
    rate_mbps_for_ratio,
    service_pps,
    tick_s,
)
from experiments.replay.session import code_stamp, host_info, run_replay, write_json  # noqa: E402
from src.open_dataset import ReplaySpec, average_packet_bytes  # noqa: E402

REFERENCE_RATIO = 2.0
REFERENCE_CAPACITY = 8
CAPACITIES = (8, 16, 32)
POLICIES = ("drop_oldest", "drop_newest", "block", "unbounded")
REPEATS = 3
PACKETS = 3000
REFRESH_HZ = 50.0
CONSUMER_DELAY_MS = 20.0
DATASET = "mitdb"

RAW = _ROOT / "measurements" / "ist" / "E1B_fixed_rate" / "raw"
OUT = _ROOT / "measurements" / "ist" / "E1B_fixed_rate"


def main() -> int:
    avg = average_packet_bytes(ReplaySpec())
    tick = tick_s(REFRESH_HZ, CONSUMER_DELAY_MS)
    rate = rate_mbps_for_ratio(
        REFERENCE_RATIO, avg, REFERENCE_CAPACITY, REFRESH_HZ, CONSUMER_DELAY_MS
    )
    cells = [
        (capacity, policy, rep)
        for capacity in CAPACITIES
        for policy in POLICIES
        for rep in range(1, REPEATS + 1)
    ]
    RAW.mkdir(parents=True, exist_ok=True)
    meta = {
        "experiment": "E1-B",
        "question": (
            "At one absolute producer rate, how do frame-FIFO capacity and "
            "admission policy change discards and post-fold staleness?"
        ),
        "fixed_rate_mbps": rate,
        "rate_matches": (
            f"E1 mitdb offered-load ratio {REFERENCE_RATIO} at capacity {REFERENCE_CAPACITY}"
        ),
        "capacities": list(CAPACITIES),
        "policies": list(POLICIES),
        "repeats": REPEATS,
        "packets": PACKETS,
        "average_packet_bytes": avg,
        "tick_s": tick,
        "planned_runs": len(cells),
        "commit": code_stamp(),
        "host": host_info(),
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }
    write_json(OUT / "metadata.json", meta)
    print(
        f"E1-B planned {len(cells)} | fixed {rate:.6f} Mbit/s | avg {avg:.1f} B",
        flush=True,
    )
    port = 23000
    total_pps = rate * 1e6 / (avg * 8.0)
    cap_s = max(120.0, PACKETS / total_pps + 45.0)
    for index, (capacity, policy, rep) in enumerate(cells, 1):
        path = RAW / f"mitdb_fixed_c{capacity}_{policy}_rep{rep}.json"
        if path.is_file():
            print(f"[{index}/{len(cells)}] skip {path.name}", flush=True)
            port += 1
            continue
        service = service_pps(capacity, REFRESH_HZ, CONSUMER_DELAY_MS)
        ratio = offered_load_ratio(rate, avg, capacity, REFRESH_HZ, CONSUMER_DELAY_MS)
        print(
            f"[{index}/{len(cells)}] cap {capacity} {policy} rep {rep} | rho {ratio:.4f}",
            flush=True,
        )
        try:
            result = run_replay(
                dataset=DATASET,
                policy=policy,
                rate_mbps=rate,
                capacity=capacity,
                refresh_hz=REFRESH_HZ,
                consumer_delay_ms=CONSUMER_DELAY_MS,
                packets=PACKETS,
                port=port,
                output_dir=OUT / "work" / path.stem,
                duration_cap_s=cap_s,
            )
        except Exception as exc:  # noqa: BLE001 - keep the matrix moving
            result = {"valid": False, "sender_error": f"{type(exc).__name__}: {exc}"}
        result.update({
            "experiment": "E1-B",
            "fixed_rate_mbps": round(rate, 6),
            "implied_offered_load_ratio": round(ratio, 6),
            "service_frame_pps": service,
            "frame_capacity": capacity,
            "repeat": rep,
            "commit": code_stamp(),
            "finished_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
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
    meta["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    meta["raw_files"] = len(list(RAW.glob('*.json')))
    write_json(OUT / "metadata.json", meta)
    print("E1-B done", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
