"""Cross-domain loopback matrix on one host.

    python -m experiments.replay.run_domains --phase short
    python -m experiments.replay.run_domains --phase steady
    python -m experiments.replay.run_domains --phase long

``short`` is 3000 datagrams at ratios 0.5, 1.0 and 2.0, frame FIFO 8,
four policies, three executions, every registered recording in DATASETS.
``steady`` is the 30 s cell with the source FIFO pinned to drop-oldest
at capacity 64, ratio 1.25, frame FIFO 8. ``long`` is that same pinned
configuration for 10 minutes on Sleep-EDF only.

Completed raw files are skipped. This runner does not rewrite the earlier
Dell matrices.
"""

from __future__ import annotations

import argparse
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
from experiments.replay.session import CONSUMER_WAIT, code_stamp, host_info, run_replay, write_json  # noqa: E402
from experiments.replay.trace import tracing_factory  # noqa: E402
from src.open_dataset import ReplaySpec, average_packet_bytes  # noqa: E402

DATASETS = (
    "mitdb",
    "gwosc",
    "cwru",
    "chbmit",
    "sleepedf",
    "iris",
    "pamap2",
    "skab",
    "metropt",
    "ims",
)
RATIOS = (0.5, 1.0, 2.0)
CAPACITY = 8
POLICIES = ("drop_oldest", "drop_newest", "block", "unbounded")
REPEATS = 3
PACKETS = 3000
REFRESH_HZ = 50.0
CONSUMER_DELAY_MS = 20.0
STEADY_S = 30.0
STEADY_RATIO = 1.25
LONG_S = 600.0
SOURCE_POLICY = "drop_oldest"
SOURCE_CAPACITY = 64

OUT = _ROOT / "measurements" / "ist" / "E5_domains"
RAW = {
    "short": OUT / "short" / "raw",
    "steady": OUT / "steady" / "raw",
    "long": OUT / "long" / "raw",
}


def _seq_factory(pipeline):
    drain = tracing_factory(pipeline)
    drain.record_seqs = True
    return drain


def _cells(phase: str, only: set[str]) -> list[tuple]:
    names = [name for name in DATASETS if name in only] if only else list(DATASETS)
    if phase == "long":
        names = [name for name in names if name == "sleepedf"]
    rows = []
    for dataset in names:
        if phase == "short":
            for ratio in RATIOS:
                for policy in POLICIES:
                    for rep in range(1, REPEATS + 1):
                        rows.append((dataset, ratio, policy, rep))
        else:
            ratio = STEADY_RATIO
            for policy in POLICIES:
                for rep in range(1, REPEATS + 1):
                    rows.append((dataset, ratio, policy, rep))
    return rows


def _path(phase: str, dataset: str, ratio: float, policy: str, rep: int) -> Path:
    return RAW[phase] / f"{dataset}_r{ratio:.2f}_c{CAPACITY}_{policy}_rep{rep}.json"


def main() -> int:
    parser = argparse.ArgumentParser(description="Cross-domain loopback matrix")
    parser.add_argument("--phase", choices=("short", "steady", "long"), required=True)
    parser.add_argument("--only", default="", help="comma-separated dataset keys")
    parser.add_argument("--port", type=int, default=24000)
    parser.add_argument(
        "--dest",
        default="",
        help="directory for this phase; default is measurements/ist/E5_domains/<phase>",
    )
    args = parser.parse_args()
    only = {item.strip() for item in args.only.split(",") if item.strip()}
    phase = args.phase
    if args.dest:
        phase_dir = Path(args.dest)
        if not phase_dir.is_absolute():
            phase_dir = _ROOT / phase_dir
        RAW[phase] = phase_dir / "raw"
    else:
        phase_dir = OUT / phase
    cells = _cells(phase, only)
    RAW[phase].mkdir(parents=True, exist_ok=True)
    spec = ReplaySpec(dataset="mitdb", max_packets=1, duration_s=1)
    avg = average_packet_bytes(spec)
    tick = tick_s(REFRESH_HZ, CONSUMER_DELAY_MS)
    meta = {
        "phase": phase,
        "datasets": [row[0] for row in cells],
        "capacity": CAPACITY,
        "policies": list(POLICIES),
        "repeats": REPEATS,
        "refresh_hz": REFRESH_HZ,
        "consumer_delay_ms": CONSUMER_DELAY_MS,
        "tick_s": tick,
        "average_packet_bytes": avg,
        "packets": PACKETS if phase == "short" else 0,
        "duration_s": {"short": None, "steady": STEADY_S, "long": LONG_S}[phase],
        "source_policy": None if phase == "short" else SOURCE_POLICY,
        "source_capacity": None if phase == "short" else SOURCE_CAPACITY,
        "planned_runs": len(cells),
        "commit": code_stamp(),
        "host": host_info(),
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }
    write_json(phase_dir / "metadata.json" if args.dest else OUT / f"{phase}_metadata.json", meta)
    print(f"{phase} planned runs: {len(cells)}", flush=True)
    port = args.port
    for index, (dataset, ratio, policy, rep) in enumerate(cells, 1):
        path = _path(phase, dataset, ratio, policy, rep)
        if path.is_file():
            print(f"[{index}/{len(cells)}] skip {path.name}", flush=True)
            port += 1
            continue
        rate = rate_mbps_for_ratio(ratio, avg, CAPACITY, REFRESH_HZ, CONSUMER_DELAY_MS)
        service = service_pps(CAPACITY, REFRESH_HZ, CONSUMER_DELAY_MS)
        total_pps = rate * 1e6 / (avg * 8.0)
        if phase == "short":
            packets = PACKETS
            cap_s = max(120.0, PACKETS / total_pps + 45.0)
            source_policy = None
            source_capacity = None
        else:
            packets = 0
            cap_s = (LONG_S if phase == "long" else STEADY_S) + 15.0
            source_policy = SOURCE_POLICY
            source_capacity = SOURCE_CAPACITY
        print(
            f"[{index}/{len(cells)}] {dataset} ratio {ratio:.2f} {policy} rep {rep} "
            f"| {rate:.3f} Mbit/s",
            flush=True,
        )
        try:
            result = run_replay(
                dataset=dataset,
                policy=policy,
                rate_mbps=rate,
                capacity=CAPACITY,
                refresh_hz=REFRESH_HZ,
                consumer_delay_ms=CONSUMER_DELAY_MS,
                packets=packets,
                port=port,
                output_dir=phase_dir / "work" / path.stem,
                duration_cap_s=cap_s if phase == "short" else (LONG_S if phase == "long" else STEADY_S),
                source_policy=source_policy,
                source_capacity=source_capacity,
                display_factory=_seq_factory if dataset == "chbmit" else tracing_factory,
            )
        except Exception as exc:  # noqa: BLE001 - keep the matrix moving
            result = {"valid": False, "sender_error": f"{type(exc).__name__}: {exc}"}
        result.update({
            "phase": phase,
            "offered_load_ratio": ratio,
            "configured_rate_mbps": round(rate, 6),
            "tick_s": tick,
            "service_frame_pps": service,
            "repeat": rep,
            "consumer_wait": CONSUMER_WAIT,
            "commit": code_stamp(),
            "finished_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "configured_ratio_check": round(
                offered_load_ratio(rate, avg, CAPACITY, REFRESH_HZ, CONSUMER_DELAY_MS), 6
            ),
        })
        if result.get("valid"):
            write_json(path, result)
        else:
            write_json(path.with_suffix(".error.json"), result)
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
    meta["raw_files"] = len(list(RAW[phase].glob("*.json")))
    write_json(phase_dir / "metadata.json" if args.dest else OUT / f"{phase}_metadata.json", meta)
    print(f"{phase} raw files: {meta['raw_files']}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
