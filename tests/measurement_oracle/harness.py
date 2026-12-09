"""Known-answer checks for the measurement contract.

Expected queue contents come from ``oracle.predict``, which does not import
the production FIFO. The production parser, FIFO and view-state fold are the
system under test.
"""

from __future__ import annotations

import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Optional

import numpy as np

from src.buffers import BoundedFIFO, Datagram, Signal
from src.metrics import Counters, LatencyMeter
from src.parser import ParserThread
from src.pipeline import PipelineConfig, StreamPipeline
from src.player import AudioArchive
from src.protocol import PacketType, encode
from src.synthetic import StreamSpec, send_stream
from tests.measurement_oracle.oracle import predict

CLOCK = 20_000


def _values(ptype: PacketType, n: int) -> np.ndarray:
    if ptype is PacketType.AUDIO:
        return np.ones(n, dtype=np.int16)
    return np.ones(n, dtype=np.float32)


def _encode(ptype: PacketType, seq: int, ts: int, n: int) -> bytes:
    return encode(ptype, 0, seq, ts, _values(ptype, n))


def _wait(pred, timeout: float = 5.0) -> bool:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if pred():
            return True
        time.sleep(0.002)
    return False


def _parse_drops(counters: Counters) -> int:
    return sum(
        value for name, value in counters.snapshot().items()
        if name.startswith("dropped_") and name != "dropped_at_shutdown"
    )


def _check(name: str, expected: Any, observed: Any) -> dict:
    return {
        "name": name,
        "expected": expected,
        "observed": observed,
        "passed": expected == observed,
    }


class _Stage:
    def __init__(self, policy: str, capacity: int, *, growth: int = 50) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.stop = threading.Event()
        self.source = BoundedFIFO(64, overflow_policy="drop_oldest", stop_event=self.stop)
        self.frame = BoundedFIFO(
            capacity,
            overflow_policy=policy,
            age_fn=lambda pkt: CLOCK - int(pkt.timestamp_ms),
            stop_event=self.stop,
            block_budget=0.0,
            unbounded_growth=growth,
        )
        self.counters = Counters()
        self.latency = LatencyMeter()
        self.archive = AudioArchive(Path(self.tmp.name), block_samples=10_000)
        self.parser = ParserThread(
            self.source, self.frame, self.archive, Signal(),
            self.counters, self.latency, self.stop,
            idle_wait=0.001, archive_audio=False,
        )
        self.parser.start()
        self.pushed_datagrams = 0

    def push_raw(self, raw: bytes) -> None:
        self.source.push(Datagram(data=raw, received_ms=CLOCK))
        self.pushed_datagrams += 1

    def push_packet(self, ptype: PacketType, seq: int, ts: int, n: int) -> None:
        self.push_raw(_encode(ptype, seq, ts, n))

    def wait_parsed(self) -> bool:
        def done() -> bool:
            snap = self.counters.snapshot()
            parsed = snap.get("parsed_packets", 0)
            audio = snap.get("parsed_audio", 0)
            dups = snap.get("duplicate_or_reorder", 0)
            # ``parsed`` is incremented before the frame push, so the frame
            # counter has to catch up before a drain is a stable observation.
            return (
                len(self.source) == 0
                and parsed + dups + _parse_drops(self.counters) >= self.pushed_datagrams
                and self.frame.stats()["pushed"] >= max(0, parsed - audio)
            )
        return _wait(done)

    def close(self) -> None:
        self.stop.set()
        self.parser.join(timeout=3)
        self.tmp.cleanup()


def _fold(packets, fold_at: int, staleness: LatencyMeter, counters: Counters) -> int:
    import src.viewstate as viewstate
    from src.viewstate import ViewState

    original = viewstate.now_ms
    viewstate.now_ms = lambda: fold_at
    try:
        state = ViewState(history=8, n_bins=8, n_channels=1, waveform_len=8)
        state.ingest(packets, LatencyMeter(), counters, staleness)
        return state.frames
    finally:
        viewstate.now_ms = original


def _fifo_case(
    name: str,
    policy: str,
    capacity: int,
    items: list[tuple[int, int]],
    *,
    growth: int = 50,
    fold_at: Optional[int] = None,
) -> list[dict]:
    stage = _Stage(policy, capacity, growth=growth)
    try:
        for seq, ts in items:
            stage.push_packet(PacketType.WAVEFORM, seq, ts, 8)
        parsed_ok = stage.wait_parsed()
        stats = stage.frame.stats()
        ages = sorted(int(v) for v in stage.frame.dropped_age._samples)
        kept_packets = stage.frame.drain()
        kept = [int(pkt.seq) for pkt in kept_packets]
        staleness = LatencyMeter()
        delivered = Counters()
        frames = 0
        if fold_at is not None and kept_packets:
            frames = _fold(kept_packets, fold_at, staleness, delivered)
            stale = staleness.snapshot()
            newest = max(ts for seq, ts in items if seq in kept)
            stale_value = int(stale["p50_ms"])
            stale_expected = fold_at - newest
        else:
            stale_value = None
            stale_expected = None
    finally:
        stage.close()

    expected = predict(policy, capacity, items, now=CLOCK, growth=growth)
    checks = [
        _check(f"{name}: parser drained the source", True, parsed_ok),
        _check(f"{name}: kept sequence ids", expected.occupancy, kept),
        _check(f"{name}: discarded sequence ids", expected.dropped, [s for s, _t in items if s not in kept]),
        _check(f"{name}: discard count", len(expected.dropped), stats["dropped"]),
        _check(f"{name}: hard-cap discards", len(expected.dropped_hard_cap), stats["dropped_hard_cap"]),
        _check(f"{name}: block-timeout discards", len(expected.dropped_block), stats["dropped_block_timeout"]),
        _check(f"{name}: max occupancy", expected.max_occupancy, stats["max_occupancy"]),
        _check(f"{name}: discard ages", sorted(age for _seq, age in expected.discard_age), ages),
        _check(
            f"{name}: pushed = kept + discarded",
            stats["pushed"],
            len(kept) + stats["dropped"],
        ),
    ]
    if fold_at is not None:
        checks.extend([
            _check(f"{name}: one staleness sample per folded view", 1 if kept else 0, frames),
            _check(
                f"{name}: post_fold_staleness = fold_clock - newest source timestamp",
                stale_expected,
                stale_value,
            ),
            _check(f"{name}: packets in the folded view", len(kept), delivered.snapshot().get("display_frames", 0)),
        ])
    if policy == "unbounded":
        checks.append(_check(f"{name}: hard-cap path triggered", True, stats["dropped_hard_cap"] > 0))
    if policy == "block":
        checks.append(_check(f"{name}: block-timeout path triggered", True, stats["dropped_block_timeout"] > 0))
    return checks


def _routing_case() -> list[dict]:
    stage = _Stage("drop_oldest", 8)
    checks: list[dict] = []
    try:
        stage.push_packet(PacketType.WAVEFORM, 1, 1000, 8)
        stage.push_raw(b"XXXX" + b"\x00" * 40)
        stage.push_packet(PacketType.SPECTRUM, 2, 2000, 8)
        stage.push_packet(PacketType.SPECTRUM, 2, 2000, 8)
        stage.push_packet(PacketType.AUDIO, 3, 3000, 8)
        stage.push_packet(PacketType.WAVEFORM, 4, 4000, 8)
        parsed_ok = stage.wait_parsed()
        snap = stage.counters.snapshot()
        kept_packets = stage.frame.drain()
        kept = [int(pkt.seq) for pkt in kept_packets]
        staleness = LatencyMeter()
        delivered = Counters()
        fold_at = 30_000
        frames = _fold(kept_packets, fold_at, staleness, delivered)
        shutdown = 0
        stats = stage.frame.stats()
    finally:
        stage.close()

    received = 6
    parsed = snap.get("parsed_packets", 0)
    dups = snap.get("duplicate_or_reorder", 0)
    malformed = _parse_drops(stage.counters)
    displayed = delivered.snapshot().get("display_frames", 0)
    checks.extend([
        _check("routing: parser drained the source", True, parsed_ok),
        _check("routing: kept sequence ids", [1, 2, 4], kept),
        _check("routing: parsed + malformed + duplicate = received", received, parsed + malformed + dups),
        _check("routing: malformed discards", 1, malformed),
        _check("routing: duplicate discards", 1, dups),
        _check("routing: audio parsed but not displayed", 1, snap.get("parsed_audio", 0)),
        _check("routing: display packets pushed", 3, stats["pushed"]),
        _check(
            "routing: pushed = displayed + fifo discards + shutdown + occupancy",
            stats["pushed"],
            displayed + stats["dropped"] + shutdown + 0,
        ),
        _check("routing: folded views", 1, frames),
        _check(
            "routing: post_fold_staleness = fold_clock - newest source timestamp",
            fold_at - 4000,
            int(staleness.snapshot()["p50_ms"]),
        ),
    ])
    return checks


def _shutdown_case() -> list[dict]:
    """Residual packets are shutdown discards, not folded samples."""
    stage = _Stage("drop_oldest", 8)
    try:
        for seq in (1, 2, 3):
            stage.push_packet(PacketType.WAVEFORM, seq, 1000 * seq, 8)
        parsed_ok = stage.wait_parsed()
        residual = stage.frame.drain()
        stage.counters.inc("dropped_at_shutdown", len(residual))
        stats = stage.frame.stats()
        snap = stage.counters.snapshot()
    finally:
        stage.close()
    displayed = 0
    return [
        _check("shutdown: parser drained the source", True, parsed_ok),
        _check("shutdown: residual packets", 3, len(residual)),
        _check("shutdown: fifo discards", 0, stats["dropped"]),
        _check(
            "shutdown: pushed = displayed + fifo discards + shutdown",
            stats["pushed"],
            displayed + stats["dropped"] + snap.get("dropped_at_shutdown", 0),
        ),
    ]


def _two_folds() -> list[dict]:
    """Two view-state updates, each stamped after its own fold."""
    stage = _Stage("drop_oldest", 4)
    staleness = LatencyMeter()
    delivered = Counters()
    try:
        stage.push_packet(PacketType.WAVEFORM, 1, 1000, 8)
        stage.push_packet(PacketType.WAVEFORM, 2, 2500, 8)
        first_ready = stage.wait_parsed()
        batch1 = stage.frame.drain()
        frames1 = _fold(batch1, 10_000, staleness, delivered)
        stage.push_packet(PacketType.WAVEFORM, 3, 4000, 8)
        stage.push_packet(PacketType.WAVEFORM, 4, 4500, 8)
        second_ready = stage.wait_parsed()
        batch2 = stage.frame.drain()
        frames2 = _fold(batch2, 12_000, staleness, delivered)
        samples = [int(v) for v in staleness._samples]
    finally:
        stage.close()
    return [
        _check("folds: first batch parsed", True, first_ready),
        _check("folds: second batch parsed", True, second_ready),
        _check("folds: first view packet count", 2, len(batch1)),
        _check("folds: second view packet count", 2, len(batch2)),
        _check("folds: view count", 2, frames1 + frames2),
        _check("folds: staleness sample 1", 10_000 - 2500, samples[0] if samples else None),
        _check("folds: staleness sample 2", 12_000 - 4500, samples[1] if len(samples) > 1 else None),
        _check(
            "folds: displayed = packets in both views",
            4,
            delivered.snapshot().get("display_frames", 0),
        ),
    ]


def _udp_chain(port: int = 24111) -> list[dict]:
    """Loopback does not have to be lossless. The frame chain still has to close."""
    tmp = tempfile.TemporaryDirectory()
    cfg = PipelineConfig(
        port=port,
        frame_capacity=4,
        overflow_policy="drop_oldest",
        refresh_hz=50.0,
        consumer_delay_ms=20.0,
        archive_audio=False,
        output_dir=Path(tmp.name),
        enable_display=False,
    )
    pipeline = StreamPipeline(cfg).start()
    spec = StreamSpec(port=port, duration_s=0.4, rate_mbps=2.0, malformed_ratio=0.0, n_bins=32, waveform_len=32, audio_len=32)
    holder: dict = {}

    def _send() -> None:
        try:
            holder["stats"] = send_stream(spec)
        except Exception as exc:  # noqa: BLE001
            holder["stats"] = {"error": f"{type(exc).__name__}: {exc}", "sent_packets": 0}

    thread = threading.Thread(target=_send, daemon=True)
    thread.start()
    thread.join(timeout=5)
    time.sleep(0.2)
    pipeline.stop()
    tmp.cleanup()
    report = pipeline.report()
    flow = report["flow"]
    frame = report["buffers"]["frame"]
    sent = int(holder.get("stats", {}).get("sent_packets", 0))
    received = int(flow["udp_received"])
    parsed = int(flow["parsed"])
    parse_drops = sum(flow["dropped_at_parse"].values())
    dups = int(flow["duplicate_or_reorder"])
    frame_in = int(flow["parsed_by_type"]["spectrum"] + flow["parsed_by_type"]["waveform"])
    frame_out = (
        int(flow["delivered_to_consumer"])
        + int(frame["dropped"])
        + int(flow["dropped_at_shutdown"])
        + int(frame["occupancy"])
    )
    return [
        _check("udp: sender finished", True, "error" not in holder.get("stats", {})),
        _check("udp: at least one datagram received", True, received > 0),
        _check("udp: parsed + parse discards + duplicates = received", received, parsed + parse_drops + dups),
        _check("udp: frame conservation closed", frame_in, frame_out),
        _check("udp: sent recorded", True, sent > 0),
    ]


def run_all_cases() -> dict:
    checks: list[dict] = []
    items = [(i, i * 1000) for i in range(1, 6)]
    checks.extend(_fifo_case("drop_oldest", "drop_oldest", 2, items, fold_at=30_000))
    checks.extend(_fifo_case("drop_newest", "drop_newest", 2, items, fold_at=30_000))
    checks.extend(_fifo_case("block", "block", 2, items[:4], fold_at=30_000))
    checks.extend(_fifo_case(
        "capped-growth", "unbounded", 2,
        [(i, i * 100) for i in range(1, 7)],
        growth=2, fold_at=30_000,
    ))
    checks.extend(_routing_case())
    checks.extend(_shutdown_case())
    checks.extend(_two_folds())
    checks.extend(_udp_chain())
    failed = [row for row in checks if not row["passed"]]
    return {
        "assertions": checks,
        "passed": len(checks) - len(failed),
        "failed": len(failed),
        "ok": not failed,
    }
