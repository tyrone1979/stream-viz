"""One headless replay or scenario run, with the ablation conservation chain."""

from __future__ import annotations

import hashlib
import json
import multiprocessing as mp
import os
import platform
import queue
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Optional

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from experiments.replay.trace import tracing_factory  # noqa: E402
from experiments.replay.workers import replay_sender, scenario_sender  # noqa: E402
from src.pipeline import PipelineConfig, StreamPipeline  # noqa: E402


_STAMP_FILES = (
    "src/buffers.py",
    "src/pipeline.py",
    "src/viewstate.py",
    "src/parser.py",
    "src/visualizer.py",
    "src/gui.py",
    "experiments/replay/trace.py",
)
CONSUMER_WAIT = "sleep"


def _file_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def code_stamp() -> dict:
    head = ""
    dirty = None
    try:
        head = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=_ROOT, text=True, stderr=subprocess.DEVNULL,
        ).strip()
        porcelain = subprocess.check_output(
            ["git", "status", "--porcelain"], cwd=_ROOT, text=True, stderr=subprocess.DEVNULL,
        )
        dirty = bool(porcelain.strip())
    except (OSError, subprocess.CalledProcessError):
        pass
    extra = {}
    source = _ROOT / "experiments" / "replay" / "SOURCE.json"
    if source.is_file():
        extra = json.loads(source.read_text(encoding="utf-8"))
    hashes = {
        rel: _file_sha256(_ROOT / rel)
        for rel in _STAMP_FILES
        if (_ROOT / rel).is_file()
    }
    return {
        "head": head or extra.get("head", ""),
        "dirty": dirty,
        "consumer_wait": CONSUMER_WAIT,
        "file_sha256": hashes,
        "source": extra,
    }


def host_info() -> dict:
    return {
        "hostname": socket.gethostname(),
        "python": platform.python_version(),
        "platform": platform.platform(),
        "cpu_count": os.cpu_count(),
    }


def _ratio(num: int, den: int) -> float:
    return round(num / den, 4) if den else 0.0


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return round(float(ordered[0]), 3)
    pos = (len(ordered) - 1) * pct / 100.0
    lo = int(pos)
    hi = min(lo + 1, len(ordered) - 1)
    frac = pos - lo
    return round(float(ordered[lo] * (1 - frac) + ordered[hi] * frac), 3)


def _finish(pipeline: StreamPipeline, stats: dict, started: float) -> dict:
    report = pipeline.report()
    flow = report["flow"]
    sent = int(stats.get("sent_packets", 0))
    received = int(flow["udp_received"])
    parsed = int(flow["parsed"])
    source = report["buffers"]["source"]
    frame = report["buffers"]["frame"]
    frame_in = int(flow["parsed_by_type"]["spectrum"] + flow["parsed_by_type"]["waveform"])
    frame_out = (
        int(flow["delivered_to_consumer"])
        + int(frame["dropped"])
        + int(flow["dropped_at_shutdown"])
        + int(frame["occupancy"])
    )
    rounds = int(report["rendered_frames"])
    stale = report["staleness_ms"]
    e2e = report["end_to_end_latency_ms"]
    ticks = list(getattr(pipeline.display, "ticks", []))
    fold_ms = [float(row["fold_ms"]) for row in ticks if row.get("packets")]
    sender_s = float(stats.get("duration_s") or 0.0)
    avg_bytes = float(stats.get("average_packet_bytes") or 0.0)
    achieved = (sent * avg_bytes * 8.0 / 1e6 / sender_s) if sender_s and avg_bytes else 0.0
    return {
        "sender_error": stats.get("error"),
        "sender": {
            "sent_packets": sent,
            "sent_malformed": int(stats.get("sent_malformed", 0)),
            "duration_s": sender_s,
            "average_packet_bytes": avg_bytes,
            "achieved_mbps": round(achieved, 4),
            "provenance": stats.get("source") or stats.get("provenance"),
            "profile": stats.get("profile"),
        },
        "conservation": {
            "sent": sent,
            "udp_received": received,
            "udp_loss": sent - received,
            "parsed": parsed,
            "delivered_to_consumer": int(flow["delivered_to_consumer"]),
            "udp_delivery_ratio": _ratio(received, sent),
            "parse_yield": flow["parse_yield"],
            "sequence_gaps": int(flow["sequence_gaps"]),
            "duplicate_or_reorder": int(flow["duplicate_or_reorder"]),
            "malformed_or_parse_discards": int(sum(flow["dropped_at_parse"].values())),
            "shutdown_discards": int(flow["dropped_at_shutdown"]),
            "frame_buffer_in": frame_in,
            "frame_buffer_out": frame_out,
            "conservation_closed": frame_in == frame_out and not stats.get("error"),
        },
        "discard": {
            "source_dropped": int(source["dropped"]),
            "source_block_timeout": int(source["dropped_block_timeout"]),
            "source_hard_cap": int(source["dropped_hard_cap"]),
            "source_max_occupancy": int(source.get("max_occupancy", 0)),
            "frame_dropped": int(frame["dropped"]),
            "frame_block_timeout": int(frame["dropped_block_timeout"]),
            "frame_hard_cap": int(frame["dropped_hard_cap"]),
            "frame_occupancy": int(frame["occupancy"]),
            "frame_max_occupancy": int(frame.get("max_occupancy", 0)),
            "dropped_age_ms_p50": frame["dropped_age_ms"]["p50_ms"],
            "dropped_age_ms_p95": frame["dropped_age_ms"]["p95_ms"],
            "dropped_age_ms_max": frame["dropped_age_ms"]["max_ms"],
        },
        "latency": {
            "e2e_p50_ms": e2e["p50_ms"],
            "e2e_p95_ms": e2e["p95_ms"],
            "ingest_p95_ms": report["ingest_latency_ms"]["p95_ms"],
            "staleness_p50_ms": stale["p50_ms"],
            "staleness_p95_ms": stale["p95_ms"],
            "staleness_max_ms": stale["max_ms"],
            "fold_ms_p50": _percentile(fold_ms, 50),
            "fold_ms_p95": _percentile(fold_ms, 95),
        },
        "throughput_mbps": report["throughput_mbps"],
        "active_receive_s": report["active_receive_s"],
        "parser_packets_per_s": round(parsed / report["active_receive_s"], 3)
        if report["active_receive_s"] else 0.0,
        "frame": {
            "rounds": rounds,
            "packets_per_frame": round(flow["delivered_to_consumer"] / rounds, 3) if rounds else 0.0,
            "mean_interval_ms": round((time.perf_counter() - started) * 1000.0 / rounds, 3) if rounds else 0.0,
        },
        "ticks": ticks,
        "shutdown_seqs": list(getattr(pipeline.display, "shutdown_seqs", [])),
        "valid": frame_in == frame_out and not stats.get("error"),
    }


def _spawn(target, spec, timeout: float) -> dict:
    ctx = mp.get_context("spawn")
    results = ctx.Queue()
    sender = ctx.Process(target=target, args=(spec, results), name="ist-source", daemon=True)
    sender.start()
    try:
        stats = results.get(timeout=timeout)
    except queue.Empty:
        stats = {"error": "sender produced no statistics"}
    if sender.is_alive():
        sender.join(timeout=3)
        if sender.is_alive():
            sender.terminate()
    return stats


def run_replay(
    *,
    dataset: str,
    policy: str,
    rate_mbps: float,
    capacity: int,
    refresh_hz: float,
    consumer_delay_ms: float,
    packets: int,
    port: int,
    output_dir: Path,
    duration_cap_s: float,
    display_factory=tracing_factory,
    source_policy: Optional[str] = None,
    unbounded_growth: int = 50,
    source_capacity: Optional[int] = None,
    bind_host: str = "127.0.0.1",
    send_host: str = "127.0.0.1",
) -> dict:
    from src.open_dataset import ReplaySpec

    cfg = PipelineConfig(
        host=bind_host,
        port=port,
        frame_capacity=capacity,
        overflow_policy=policy,
        source_policy=source_policy,
        source_capacity=source_capacity or 4096,
        unbounded_growth=unbounded_growth,
        refresh_hz=refresh_hz,
        consumer_delay_ms=consumer_delay_ms,
        archive_audio=False,
        output_dir=output_dir,
        enable_display=False,
    )
    spec = ReplaySpec(
        host=send_host,
        port=port,
        duration_s=duration_cap_s,
        rate_mbps=rate_mbps,
        malformed_ratio=0.0,
        n_bins=cfg.n_bins,
        waveform_len=256,
        audio_len=512,
        sample_rate=cfg.sample_rate,
        dataset=dataset,
        loop=True,
        max_packets=packets,
    )
    pipeline = StreamPipeline(cfg, display_factory=display_factory).start()
    started = time.perf_counter()
    stats = _spawn(replay_sender, spec, duration_cap_s + 40)
    pipeline.stop()
    result = _finish(pipeline, stats, started)
    result.update({
        "dataset": dataset,
        "policy": policy,
        "target_rate_mbps": rate_mbps,
        "frame_capacity": capacity,
        "display_refresh_hz": refresh_hz,
        "consumer_delay_ms": consumer_delay_ms,
        "packets": packets,
        "source_policy": source_policy or policy,
        "source_capacity": source_capacity or 4096,
        "unbounded_growth": unbounded_growth,
        "consumer_wait": CONSUMER_WAIT,
    })
    return result


def run_scenario(
    *,
    policy: str,
    seed: int,
    port: int,
    output_dir: Path,
    capacity: int = 16,
    refresh_hz: float = 20.0,
    duration_s: float = 12.0,
    base_rate_mbps: float = 3.0,
    burst_s: float = 0.9,
    outage_s: float = 0.4,
) -> dict:
    from src.scenarios import ArrayScenarioSpec

    cfg = PipelineConfig(
        port=port,
        frame_capacity=capacity,
        overflow_policy=policy,
        refresh_hz=refresh_hz,
        consumer_delay_ms=0.0,
        archive_audio=False,
        output_dir=output_dir,
        enable_display=False,
    )
    spec = ArrayScenarioSpec(
        port=port,
        duration_s=duration_s,
        base_rate_mbps=base_rate_mbps,
        n_sensors=6,
        seed=seed,
        cycle_s=3.0,
        burst_s=burst_s,
        outage_s=outage_s,
        burst_gain=3.0,
        malformed_ratio=0.0,
        n_bins=cfg.n_bins,
    )
    pipeline = StreamPipeline(cfg, display_factory=tracing_factory).start()
    started = time.perf_counter()
    stats = _spawn(scenario_sender, spec, duration_s + 40)
    pipeline.stop()
    result = _finish(pipeline, stats, started)
    result.update({
        "policy": policy,
        "seed": seed,
        "frame_capacity": capacity,
        "display_refresh_hz": refresh_hz,
        "duration_s": duration_s,
        "base_rate_mbps": base_rate_mbps,
        "burst_s": burst_s,
        "outage_s": outage_s,
        "workload": {"data_status": "synthetic"},
    })
    return result


def write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    temporary.replace(path)


def read_json(path: Path) -> Optional[dict]:
    if not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8"))
