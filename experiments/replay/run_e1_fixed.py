"""Fixed-duration capacity runs with the source FIFO pinned to drop-oldest.

    python -m experiments.replay.run_e1_fixed

Each matrix run lasts 30 s. The packet count is not fixed, so a higher rate
is not a shorter run. The frame FIFO receives the policy under test. The
source FIFO is drop-oldest with 64 datagrams on every run, so a stalled
parser cannot accumulate seconds of datagrams there. A separate cap check uses an 800 ms
injected tick so the 50x frame-FIFO limit can fill within one tick.
Completed raw files are skipped.
"""

from __future__ import annotations

import json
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

DURATION_S = 30.0
RATIOS = (1.25, 1.5, 2.0)
CAPACITIES = (8, 16, 32)
POLICIES = ("drop_oldest", "drop_newest", "block", "unbounded")
REPEATS = 3
REFRESH_HZ = 50.0
CONSUMER_DELAY_MS = 20.0
DATASET = "mitdb"
SOURCE_POLICY = "drop_oldest"
SOURCE_CAPACITY = 64
GROWTH = 50

# One below-saturation control at the smallest frame FIFO.
CONTROL = (0.5, 8)

# 800 ms tick at the rate that is rho=2 for a 20 ms tick and C=8.
# About 640 frame packets arrive in one tick; the 50x cap is 400.
CAP_DELAY_MS = 800.0
CAP_RATE_MBPS = 11.776
CAP_CAPACITY = 8
CAP_POLICIES = ("drop_oldest", "unbounded")

RAW = _ROOT / "measurements" / "ist" / "E1C_fixed_duration" / "raw"
OUT = _ROOT / "measurements" / "ist" / "E1C_fixed_duration"


def _median(values: list[float]) -> float:
    ordered = sorted(values)
    if not ordered:
        return 0.0
    mid = len(ordered) // 2
    if len(ordered) % 2:
        return round(float(ordered[mid]), 4)
    return round((ordered[mid - 1] + ordered[mid]) / 2.0, 4)


def _slope(row: dict) -> float | None:
    points = [
        (float(tick["t_ms"]) / 1000.0, float(tick["staleness_ms"]))
        for tick in row.get("ticks", [])
        if tick.get("packets") and "staleness_ms" in tick
    ]
    if len(points) < 2:
        return None
    n = len(points)
    mx = sum(p[0] for p in points) / n
    my = sum(p[1] for p in points) / n
    den = sum((p[0] - mx) ** 2 for p in points)
    if den == 0:
        return None
    num = sum((p[0] - mx) * (p[1] - my) for p in points)
    return num / den


def _n_folds(row: dict) -> int:
    return sum(1 for tick in row.get("ticks", []) if "staleness_ms" in tick)


def _matrix_cells() -> list[tuple]:
    cells = [
        ("matrix", ratio, capacity, policy, rep, CONSUMER_DELAY_MS, GROWTH, None)
        for ratio in RATIOS
        for capacity in CAPACITIES
        for policy in POLICIES
        for rep in range(1, REPEATS + 1)
    ]
    ratio, capacity = CONTROL
    cells.extend(
        ("matrix", ratio, capacity, policy, rep, CONSUMER_DELAY_MS, GROWTH, None)
        for policy in POLICIES
        for rep in range(1, REPEATS + 1)
    )
    cells.extend(
        ("cap", None, CAP_CAPACITY, policy, rep, CAP_DELAY_MS, GROWTH, CAP_RATE_MBPS)
        for policy in CAP_POLICIES
        for rep in range(1, REPEATS + 1)
    )
    return cells


def _path(kind: str, ratio, capacity: int, policy: str, rep: int, delay_ms: float) -> Path:
    if kind == "cap":
        return RAW / f"cap_d{delay_ms:.0f}_c{capacity}_{policy}_rep{rep}.json"
    return RAW / f"mitdb_r{ratio:.2f}_c{capacity}_{policy}_rep{rep}.json"


def _run_one(kind, ratio, capacity, policy, rep, delay_ms, growth, rate_override, port: int) -> dict:
    avg = average_packet_bytes(ReplaySpec())
    if rate_override is None:
        rate = rate_mbps_for_ratio(ratio, avg, capacity, REFRESH_HZ, delay_ms)
        nominal = ratio
    else:
        rate = rate_override
        nominal = offered_load_ratio(rate, avg, capacity, REFRESH_HZ, delay_ms)
    path = _path(kind, ratio, capacity, policy, rep, delay_ms)
    print(
        f"{path.name} | {rate:.3f} Mbit/s | delay {delay_ms:.0f} ms | growth {growth}",
        flush=True,
    )
    try:
        result = run_replay(
            dataset=DATASET,
            policy=policy,
            rate_mbps=rate,
            capacity=capacity,
            refresh_hz=REFRESH_HZ,
            consumer_delay_ms=delay_ms,
            packets=0,
            port=port,
            output_dir=OUT / "work" / path.stem,
            duration_cap_s=DURATION_S,
            source_policy=SOURCE_POLICY,
            source_capacity=SOURCE_CAPACITY,
            unbounded_growth=growth,
        )
    except Exception as exc:  # noqa: BLE001 - keep the matrix moving
        result = {"valid": False, "sender_error": f"{type(exc).__name__}: {exc}"}
    service = service_pps(capacity, REFRESH_HZ, delay_ms)
    result.update({
        "kind": kind,
        "offered_load_ratio": round(float(nominal), 6),
        "configured_rate_mbps": round(rate, 6),
        "tick_s": tick_s(REFRESH_HZ, delay_ms),
        "service_frame_pps": service,
        "average_packet_bytes_nominal": avg,
        "repeat": rep,
        "fixed_duration_s": DURATION_S,
        "commit": code_stamp(),
        "finished_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
    })
    sent = int(result.get("sender", {}).get("sent_packets", 0) or 0)
    sender_s = float(result.get("sender", {}).get("duration_s", 0) or 0)
    achieved_frame = (sent / sender_s) * 0.5 if sender_s else 0.0
    measured_tick_s = float(result.get("frame", {}).get("mean_interval_ms", 0) or 0) / 1000.0
    measured_service = capacity / measured_tick_s if measured_tick_s else 0.0
    result["achieved_load_ratio"] = round(achieved_frame / service, 4) if service else 0.0
    result["effective_load_ratio"] = (
        round(achieved_frame / measured_service, 4) if measured_service else 0.0
    )
    result["staleness_n"] = _n_folds(result)
    slope = _slope(result)
    result["staleness_slope_ms_per_s"] = None if slope is None else round(slope, 3)
    write_json(path, result)
    if result.get("valid"):
        print(
            f"    stale p95 {result['latency']['staleness_p95_ms']} ms | "
            f"n {result['staleness_n']} | slope {result['staleness_slope_ms_per_s']} | "
            f"frame discards {result['discard']['frame_dropped']} | "
            f"hard cap {result['discard']['frame_hard_cap']} | "
            f"source drops {result['discard']['source_dropped']} | "
            f"source occ {result['discard']['source_max_occupancy']}",
            flush=True,
        )
    else:
        print(f"    INVALID {result.get('sender_error')}", flush=True)
    return result


def _summarize() -> list[dict]:
    groups: dict[tuple, list[dict]] = {}
    for path in sorted(RAW.glob("*.json")):
        row = json.loads(path.read_text(encoding="utf-8"))
        key = (
            row.get("kind"),
            row.get("offered_load_ratio"),
            row.get("frame_capacity"),
            row.get("policy"),
            row.get("consumer_delay_ms"),
        )
        groups.setdefault(key, []).append(row)
    summary = []
    for key, rows in sorted(groups.items(), key=lambda item: (str(item[0][0]), item[0][1] or 0, item[0][2] or 0, str(item[0][3]))):
        valid = [row for row in rows if row.get("valid")]
        used = valid or rows

        def col(getter):
            return [float(getter(row)) for row in used]

        summary.append({
            "kind": key[0],
            "offered_load_ratio": key[1],
            "frame_capacity": key[2],
            "policy": key[3],
            "consumer_delay_ms": key[4],
            "repeats": len(rows),
            "valid_runs": len(valid),
            "staleness_p95_median": _median(col(lambda row: row["latency"]["staleness_p95_ms"])),
            "discard_median": _median(col(lambda row: row["discard"]["frame_dropped"])),
            "hard_cap_median": _median(col(lambda row: row["discard"]["frame_hard_cap"])),
            "source_dropped_median": _median(col(lambda row: row["discard"]["source_dropped"])),
            "source_occupancy_median": _median(col(lambda row: row["discard"]["source_max_occupancy"])),
            "n_median": _median(col(lambda row: row.get("staleness_n") or 0)),
            "tick_ms_median": _median(col(lambda row: row["frame"]["mean_interval_ms"])),
            "effective_load_median": _median(col(lambda row: row.get("effective_load_ratio") or 0)),
            "slope_median": _median([
                float(row["staleness_slope_ms_per_s"])
                for row in used
                if row.get("staleness_slope_ms_per_s") is not None
            ]),
            "duration_s_median": _median(col(lambda row: row["sender"]["duration_s"])),
        })
    return summary


def main() -> int:
    RAW.mkdir(parents=True, exist_ok=True)
    cells = _matrix_cells()
    meta = {
        "experiment": "E1C",
        "duration_s": DURATION_S,
        "packets": 0,
        "source_policy": SOURCE_POLICY,
        "source_capacity": SOURCE_CAPACITY,
        "unbounded_growth": GROWTH,
        "ratios": list(RATIOS),
        "capacities": list(CAPACITIES),
        "policies": list(POLICIES),
        "control": {"ratio": CONTROL[0], "capacity": CONTROL[1]},
        "cap_check": {
            "consumer_delay_ms": CAP_DELAY_MS,
            "rate_mbps": CAP_RATE_MBPS,
            "capacity": CAP_CAPACITY,
            "policies": list(CAP_POLICIES),
            "growth": GROWTH,
        },
        "planned_runs": len(cells),
        "commit": code_stamp(),
        "host": host_info(),
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }
    write_json(OUT / "metadata.json", meta)
    print(f"E1C planned runs: {len(cells)} | {DURATION_S:.0f} s each", flush=True)
    port = 24000
    for index, cell in enumerate(cells, 1):
        kind, ratio, capacity, policy, rep, delay_ms, growth, rate_override = cell
        path = _path(kind, ratio, capacity, policy, rep, delay_ms)
        print(f"[{index}/{len(cells)}]", end=" ", flush=True)
        if path.is_file():
            print(f"skip {path.name}", flush=True)
            port += 1
            continue
        _run_one(kind, ratio, capacity, policy, rep, delay_ms, growth, rate_override, port)
        port += 1
    summary = _summarize()
    import csv
    path = OUT / "summary.csv"
    with path.open("w", newline="", encoding="utf-8") as handle:
        if summary:
            writer = csv.DictWriter(handle, fieldnames=list(summary[0].keys()))
            writer.writeheader()
            writer.writerows(summary)
    print(f"summary cells: {len(summary)}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
