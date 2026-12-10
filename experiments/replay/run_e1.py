"""E1: offered-load ratio x FIFO capacity x admission policy.

    python -m experiments.replay.run_e1

The ratio is producer frame-packet rate divided by consumer service capacity.
See experiments/replay/load_ratio.py. Completed raw files are skipped, so a
restart continues the matrix instead of overwriting it.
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

RATIOS = (0.5, 0.8, 1.0, 1.25, 1.5, 2.0, 3.0)
CAPACITIES = (8, 16, 32)
POLICIES = ("drop_oldest", "drop_newest", "block", "unbounded")
REPEATS = 3
PACKETS = 3000
REFRESH_HZ = 50.0
CONSUMER_DELAY_MS = 20.0
PRIMARY = "mitdb"
# Smaller second-recording check: low, near saturation, and high overload.
SUBSET_RATIOS = (0.5, 1.0, 3.0)
SUBSET_CAPACITIES = (8,)
SUBSET = "gwosc"

RAW = _ROOT / "measurements" / "ist" / "E1_rate_capacity" / "raw"
OUT = _ROOT / "measurements" / "ist" / "E1_rate_capacity"


def _median(values: list[float]) -> float:
    ordered = sorted(values)
    if not ordered:
        return 0.0
    mid = len(ordered) // 2
    if len(ordered) % 2:
        return round(float(ordered[mid]), 4)
    return round((ordered[mid - 1] + ordered[mid]) / 2.0, 4)


def _cells() -> list[tuple[str, float, int, str, int]]:
    rows = [
        (PRIMARY, ratio, capacity, policy, rep)
        for ratio in RATIOS
        for capacity in CAPACITIES
        for policy in POLICIES
        for rep in range(1, REPEATS + 1)
    ]
    rows.extend(
        (SUBSET, ratio, capacity, policy, rep)
        for ratio in SUBSET_RATIOS
        for capacity in SUBSET_CAPACITIES
        for policy in POLICIES
        for rep in range(1, REPEATS + 1)
    )
    return rows


def _path(dataset: str, ratio: float, capacity: int, policy: str, rep: int) -> Path:
    return RAW / f"{dataset}_r{ratio:.2f}_c{capacity}_{policy}_rep{rep}.json"


def _summarize(paths: list[Path]) -> list[dict]:
    groups: dict[tuple, list[dict]] = {}
    for path in paths:
        row = __import__("json").loads(path.read_text(encoding="utf-8"))
        key = (row["dataset"], row["offered_load_ratio"], row["frame_capacity"], row["policy"])
        groups.setdefault(key, []).append(row)
    summary = []
    for key, rows in sorted(groups.items(), key=lambda item: (item[0][0], item[0][1], item[0][2], item[0][3])):
        valid = [row for row in rows if row.get("valid")]
        used = valid or rows

        def col(name, section):
            return [float(row[section][name]) for row in used]

        stale = col("staleness_p95_ms", "latency")
        drops = col("frame_dropped", "discard")
        summary.append({
            "dataset": key[0],
            "offered_load_ratio": key[1],
            "frame_capacity": key[2],
            "policy": key[3],
            "repeats": len(rows),
            "valid_runs": len(valid),
            "invalid_runs": len(rows) - len(valid),
            "discard_median": _median(drops),
            "discard_min": min(drops) if drops else None,
            "discard_max": max(drops) if drops else None,
            "staleness_p95_median": _median(stale),
            "staleness_p95_min": min(stale) if stale else None,
            "staleness_p95_max": max(stale) if stale else None,
            "staleness_p50_median": _median(col("staleness_p50_ms", "latency")),
            "staleness_max_median": _median(col("staleness_max_ms", "latency")),
            "discard_age_p50_median": _median(col("dropped_age_ms_p50", "discard")),
            "packets_per_frame_median": _median(col("packets_per_frame", "frame")),
            "max_occupancy_median": _median(col("frame_max_occupancy", "discard")),
            "achieved_load_ratio_median": _median(
                [float(row.get("achieved_load_ratio", 0.0)) for row in used]
            ),
            "hard_cap_median": _median(col("frame_hard_cap", "discard")),
        })
    return summary


def _write_summary(summary: list[dict]) -> None:
    import csv
    path = OUT / "summary.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    if not summary:
        path.write_text("", encoding="utf-8")
        return
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(summary[0].keys()))
        writer.writeheader()
        writer.writerows(summary)


def main() -> int:
    avg = average_packet_bytes(ReplaySpec())
    tick = tick_s(REFRESH_HZ, CONSUMER_DELAY_MS)
    cells = _cells()
    meta = {
        "experiment": "E1",
        "definition": (
            "offered_load_ratio = frame_packets_per_second / (capacity / tick_s); "
            "frame packets are the spectrum and waveform datagrams (half of the "
            "four-datagram recorded frame); tick_s = max(1/refresh_hz, consumer_delay_ms/1000)"
        ),
        "average_packet_bytes": avg,
        "refresh_hz": REFRESH_HZ,
        "consumer_delay_ms": CONSUMER_DELAY_MS,
        "tick_s": tick,
        "packets": PACKETS,
        "ratios": list(RATIOS),
        "capacities": list(CAPACITIES),
        "policies": list(POLICIES),
        "repeats": REPEATS,
        "primary_dataset": PRIMARY,
        "subset": {
            "dataset": SUBSET,
            "ratios": list(SUBSET_RATIOS),
            "capacities": list(SUBSET_CAPACITIES),
        },
        "planned_runs": len(cells),
        "commit": code_stamp(),
        "host": host_info(),
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }
    write_json(OUT / "metadata.json", meta)
    print(f"E1 planned runs: {len(cells)} | tick {tick*1000:.1f} ms | avg packet {avg:.1f} B", flush=True)
    port = 22000
    for index, (dataset, ratio, capacity, policy, rep) in enumerate(cells, 1):
        path = _path(dataset, ratio, capacity, policy, rep)
        if path.is_file():
            print(f"[{index}/{len(cells)}] skip {path.name}", flush=True)
            port += 1
            continue
        rate = rate_mbps_for_ratio(ratio, avg, capacity, REFRESH_HZ, CONSUMER_DELAY_MS)
        service = service_pps(capacity, REFRESH_HZ, CONSUMER_DELAY_MS)
        total_pps = rate * 1e6 / (avg * 8.0)
        cap_s = max(120.0, PACKETS / total_pps + 45.0)
        print(
            f"[{index}/{len(cells)}] {dataset} ratio {ratio:.2f} cap {capacity} "
            f"{policy} rep {rep} | {rate:.3f} Mbit/s",
            flush=True,
        )
        try:
            result = run_replay(
                dataset=dataset,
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
            "offered_load_ratio": ratio,
            "configured_rate_mbps": round(rate, 6),
            "tick_s": tick,
            "service_frame_pps": service,
            "average_packet_bytes_nominal": avg,
            "repeat": rep,
            "commit": code_stamp(),
            "finished_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        })
        sent = int(result.get("sender", {}).get("sent_packets", 0) or 0)
        sender_s = float(result.get("sender", {}).get("duration_s", 0) or 0)
        achieved_frame = (sent / sender_s) * 0.5 if sender_s else 0.0
        result["achieved_load_ratio"] = round(achieved_frame / service, 4) if service else 0.0
        result["configured_ratio_check"] = round(
            offered_load_ratio(rate, avg, capacity, REFRESH_HZ, CONSUMER_DELAY_MS), 6
        )
        write_json(path, result)
        port += 1
        if result.get("valid"):
            print(
                f"    stale p95 {result['latency']['staleness_p95_ms']} ms | "
                f"frame discards {result['discard']['frame_dropped']} | "
                f"chain ok",
                flush=True,
            )
        else:
            print(f"    INVALID {result.get('sender_error')}", flush=True)

    paths = sorted(RAW.glob("*.json"))
    summary = _summarize(paths)
    _write_summary(summary)
    meta["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    meta["raw_files"] = len(paths)
    meta["invalid_runs"] = sum(row["invalid_runs"] for row in summary)
    write_json(OUT / "metadata.json", meta)
    print(f"E1 raw files: {len(paths)} | invalid cells counted in summary", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
