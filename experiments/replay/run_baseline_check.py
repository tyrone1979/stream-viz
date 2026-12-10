"""Re-run two archived ablation cells and record the difference.

    python -m experiments.replay.run_baseline_check

Uses the original ablation runner. A host difference is written down. The
archived JSON is not modified. A broken conservation chain or a sender error
exits 1.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from examples.run_policy_ablation import _one_run  # noqa: E402
from experiments.replay.session import code_stamp, host_info, write_json  # noqa: E402

ARCHIVE = _ROOT / "measurements" / "policy_ablation.json"
OUT = _ROOT / "research" / "ist_migration" / "baseline_verification.json"
REPORT = _ROOT / "research" / "ist_migration" / "baseline_verification.md"

CELLS = (
    ("mitdb", "drop_oldest", 8.0, 20.0),
    ("mitdb", "block", 8.0, 20.0),
)


def _archived(data: dict, dataset: str, policy: str, rate: float, delay: float) -> dict | None:
    for run in data.get("runs", []):
        if (
            run.get("dataset") == dataset
            and run.get("policy") == policy
            and float(run.get("target_rate_mbps", -1)) == rate
            and float(run.get("consumer_delay_ms", -1)) == delay
            and int(run.get("repeat_index", 0)) == 1
        ):
            return run
    return None


def main() -> int:
    archive = json.loads(ARCHIVE.read_text(encoding="utf-8"))
    workload = archive.get("workload", {})
    rows = []
    port = 21100
    failed = False
    for dataset, policy, rate, delay in CELLS:
        print(f"baseline {dataset} {policy} {rate} Mbit/s {delay} ms", flush=True)
        fresh = _one_run(
            dataset, policy, rate,
            int(workload.get("frame_capacity", 8)),
            float(workload.get("display_refresh_hz", 50.0)),
            delay,
            float(workload.get("seconds_per_run", 40.0)),
            int(workload.get("packets_per_run", 3000)),
            int(workload.get("recv_buf_bytes", 0)),
            port,
            _ROOT / "measurements" / "ist" / "baseline_check" / f"{policy}",
        )
        port += 1
        old = _archived(archive, dataset, policy, rate, delay)
        comparison = {
            "dataset": dataset,
            "policy": policy,
            "rate_mbps": rate,
            "consumer_delay_ms": delay,
            "fresh_conservation_closed": fresh["conservation"]["conservation_closed"],
            "fresh_sender_error": fresh["sender_error"],
            "fresh_staleness_p95_ms": fresh["latency"]["staleness_p95_ms"],
            "fresh_frame_dropped": fresh["discard"]["frame_dropped"],
            "archived_repeat": 1,
            "archived_staleness_p95_ms": None if old is None else old["latency"]["staleness_p95_ms"],
            "archived_frame_dropped": None if old is None else old["discard"]["frame_dropped"],
        }
        if old is not None:
            comparison["staleness_p95_delta_ms"] = round(
                fresh["latency"]["staleness_p95_ms"] - old["latency"]["staleness_p95_ms"], 3
            )
            comparison["frame_dropped_delta"] = (
                fresh["discard"]["frame_dropped"] - old["discard"]["frame_dropped"]
            )
        rows.append(comparison)
        if fresh["sender_error"] or not fresh["conservation"]["conservation_closed"]:
            failed = True
    payload = {
        "commit": code_stamp(),
        "host": host_info(),
        "finished_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "note": (
            "One repeat on this host against archived repeat 1. "
            "A numeric delta is a host difference. The archived file was not rewritten."
        ),
        "rows": rows,
    }
    write_json(OUT, payload)
    lines = [
        "# Baseline verification subset",
        "",
        "Two archived cells were run once with `examples/run_policy_ablation.py`. The archived `measurements/policy_ablation.json` was not modified.",
        "",
        "| Cell | Fresh staleness p95 | Archived rep 1 | Fresh frame discards | Archived | Chain |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for row in rows:
        lines.append(
            f"| {row['dataset']} {row['policy']} {row['rate_mbps']} Mbit/s {row['consumer_delay_ms']} ms | "
            f"{row['fresh_staleness_p95_ms']} | {row['archived_staleness_p95_ms']} | "
            f"{row['fresh_frame_dropped']} | {row['archived_frame_dropped']} | "
            f"{'closed' if row['fresh_conservation_closed'] else 'BROKEN'} |"
        )
    lines.append("")
    REPORT.write_text("\n".join(lines), encoding="utf-8")
    print(REPORT.read_text(encoding="utf-8"), flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
