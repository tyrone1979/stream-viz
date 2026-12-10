"""E3: dashboard polling on the current software version.

    python -m experiments.replay.run_e3

Modes share one recording, one packet count, one rate, one capacity and one
consumer tick. Headless uses the drain consumer. The other modes serve
``/api/state`` from the production dashboard cache. Repeats are executions of
that same input, not new recordings.
"""

from __future__ import annotations

import os
import sys
import threading
import time
import urllib.request
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from experiments.replay.session import (  # noqa: E402
    CONSUMER_WAIT,
    _finish,
    _spawn,
    code_stamp,
    host_info,
    write_json,
)
from experiments.replay.trace import tracing_factory  # noqa: E402
from experiments.replay.workers import replay_sender  # noqa: E402
from src.gui import GuiConsumer, StreamVizApp, StreamVizServer  # noqa: E402
from src.open_dataset import ReplaySpec  # noqa: E402
from src.pipeline import PipelineConfig, StreamPipeline  # noqa: E402

MODES = (
    ("headless", 0.0),
    ("connected_idle", 0.0),
    ("poll_1hz", 1.0),
    ("poll_4hz", 4.0),
    ("poll_8hz", 8.0),
)
POLICIES = ("drop_oldest", "unbounded")
REPEATS = 3
PACKETS = 6000
RATE_MBPS = 8.0
CAPACITY = 8
REFRESH_HZ = 50.0
CONSUMER_DELAY_MS = 20.0
DATASET = "mitdb"
OUT = _ROOT / "measurements" / "ist" / "E3_observer_effect"
RAW = OUT / "raw"


class TracingGui(GuiConsumer):
    """GuiConsumer loop plus the same per-tick record the headless drain keeps."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.ticks: list[dict] = []
        self._t0 = time.perf_counter()

    def _run(self) -> None:
        budget = max(1.0 / self.refresh_hz, self.consumer_delay_ms / 1000.0)
        try:
            while not self.stop_event.is_set():
                started = time.perf_counter()
                occupancy = len(self.frame_buffer)
                packets = self.frame_buffer.drain()
                if packets:
                    self.state.ingest(packets, self.latency, self.counters, self.staleness)
                spent = time.perf_counter() - started
                row = {
                    "t_ms": round((started - self._t0) * 1000.0, 1),
                    "occupancy_before": occupancy,
                    "packets": len(packets) if packets else 0,
                    "fold_ms": round(spent * 1000.0, 3),
                }
                if packets and self.staleness is not None and self.staleness._samples:
                    row["staleness_ms"] = round(float(self.staleness._samples[-1]), 3)
                self.ticks.append(row)
                remaining = budget - spent
                if remaining > 0.0:
                    time.sleep(remaining)
        finally:
            residual = self.frame_buffer.drain()
            if residual:
                self.counters.inc("dropped_at_shutdown", len(residual))


def _proc_jiffies(pid: int | None = None) -> int | None:
    path = Path("/proc/self/stat") if pid is None else Path(f"/proc/{pid}/stat")
    if not path.is_file():
        return None
    rest = path.read_text(encoding="utf-8").rsplit(")", 1)[-1].split()
    return int(rest[11]) + int(rest[12])


def _machine_cpu() -> tuple[int, int] | None:
    stat = Path("/proc/stat")
    if not stat.is_file():
        return None
    parts = [int(x) for x in stat.read_text(encoding="utf-8").splitlines()[0].split()[1:]]
    idle = parts[3] + (parts[4] if len(parts) > 4 else 0)
    return sum(parts), idle


def _poll(url: str, hz: float, stop: threading.Event, latencies: list[float]) -> None:
    period = 1.0 / hz
    while not stop.is_set():
        started = time.perf_counter()
        try:
            with urllib.request.urlopen(url, timeout=2) as response:
                response.read()
            latencies.append(time.perf_counter() - started)
        except Exception:
            latencies.append(-1.0)
        remaining = period - (time.perf_counter() - started)
        if remaining > 0.0:
            time.sleep(remaining)


def _once(url: str, latencies: list[float]) -> None:
    for _attempt in range(20):
        started = time.perf_counter()
        try:
            with urllib.request.urlopen(url, timeout=2) as response:
                response.read()
            latencies.append(time.perf_counter() - started)
            return
        except Exception:
            time.sleep(0.05)
    latencies.append(-1.0)


def main() -> int:
    cells = [
        (mode, hz, policy, rep)
        for mode, hz in MODES
        for policy in POLICIES
        for rep in range(1, REPEATS + 1)
    ]
    write_json(OUT / "metadata.json", {
        "experiment": "E3",
        "dataset": DATASET,
        "rate_mbps": RATE_MBPS,
        "packets": PACKETS,
        "frame_capacity": CAPACITY,
        "refresh_hz": REFRESH_HZ,
        "consumer_delay_ms": CONSUMER_DELAY_MS,
        "modes": [{"name": name, "poll_hz": hz} for name, hz in MODES],
        "policies": list(POLICIES),
        "repeats": REPEATS,
        "note": (
            "connected_idle serves the dashboard and issues two GETs. "
            "poll_* issues GETs at the named rate for the whole send. "
            "This is the current process, not an earlier software version."
        ),
        "planned_runs": len(cells),
        "commit": code_stamp(),
        "host": host_info(),
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
    })
    print(f"E3 planned runs: {len(cells)}", flush=True)
    udp = 27000
    http = 18180
    for index, (mode, hz, policy, rep) in enumerate(cells, 1):
        path = RAW / f"{mode}_{policy}_rep{rep}.json"
        if path.is_file():
            print(f"[{index}/{len(cells)}] skip {path.name}", flush=True)
            udp += 1
            http += 1
            continue
        print(f"[{index}/{len(cells)}] {mode} {policy} rep {rep}", flush=True)
        cfg = PipelineConfig(
            port=udp,
            frame_capacity=CAPACITY,
            overflow_policy=policy,
            refresh_hz=REFRESH_HZ,
            consumer_delay_ms=CONSUMER_DELAY_MS,
            archive_audio=False,
            output_dir=OUT / "work" / path.stem,
            enable_display=False,
        )
        spec = ReplaySpec(
            port=udp,
            duration_s=PACKETS / 200.0 + 30.0,
            rate_mbps=RATE_MBPS,
            malformed_ratio=0.0,
            n_bins=cfg.n_bins,
            waveform_len=256,
            audio_len=512,
            sample_rate=cfg.sample_rate,
            dataset=DATASET,
            loop=True,
            max_packets=PACKETS,
        )
        app = StreamVizApp(udp_port=udp, output_dir=cfg.output_dir)
        server = None
        server_thread = None
        poll_stop = threading.Event()
        poll_thread = None
        latencies: list[float] = []

        def factory(pipeline, _app=app):
            consumer = TracingGui(
                frame_buffer=pipeline.frame_buffer,
                ready_signal=pipeline.ready_signal,
                counters=pipeline.counters,
                latency=pipeline.display_latency,
                stop_event=pipeline.stop_event,
                refresh_hz=pipeline.config.refresh_hz,
                history=pipeline.config.history,
                n_bins=pipeline.config.n_bins,
                n_channels=pipeline.config.n_channels,
                staleness=pipeline.staleness,
                consumer_delay_ms=pipeline.config.consumer_delay_ms,
            )
            if mode != "headless":
                _app.pipeline = pipeline
                _app.consumer = consumer
                _app.status = "running"
            return consumer

        if mode == "headless":
            pipeline = StreamPipeline(cfg, display_factory=tracing_factory).start()
        else:
            pipeline = StreamPipeline(cfg, display_factory=factory).start()
            server = StreamVizServer(("127.0.0.1", http), app)
            server_thread = threading.Thread(target=server.serve_forever, name="e3-http", daemon=True)
            server_thread.start()
            url = f"http://127.0.0.1:{http}/api/state"
            if mode == "connected_idle":
                _once(url, latencies)
            else:
                poll_thread = threading.Thread(
                    target=_poll, args=(url, hz, poll_stop, latencies), daemon=True,
                )
                poll_thread.start()

        cpu0 = _machine_cpu()
        proc0 = _proc_jiffies()
        wall0 = time.perf_counter()
        try:
            stats = _spawn(replay_sender, spec, spec.duration_s + 40)
        except Exception as exc:  # noqa: BLE001
            stats = {"error": f"{type(exc).__name__}: {exc}"}
        wall1 = time.perf_counter()
        cpu1 = _machine_cpu()
        proc1 = _proc_jiffies()
        if mode == "connected_idle":
            _once(f"http://127.0.0.1:{http}/api/state", latencies)
        poll_stop.set()
        if poll_thread is not None:
            poll_thread.join(timeout=2)
        if server is not None:
            server.shutdown()
            server.server_close()
        pipeline.stop()
        result = _finish(pipeline, stats, wall0)
        ok_lat = [v for v in latencies if v >= 0]
        machine = None
        if cpu0 and cpu1 and cpu1[0] > cpu0[0]:
            machine = round(1.0 - (cpu1[1] - cpu0[1]) / (cpu1[0] - cpu0[0]), 4)
        proc = None
        if proc0 is not None and proc1 is not None and wall1 > wall0:
            hz = os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else 100
            proc = round((proc1 - proc0) / hz / (wall1 - wall0), 4)
        result.update({
            "mode": mode,
            "poll_hz": hz,
            "dataset": DATASET,
            "policy": policy,
            "repeat": rep,
            "target_rate_mbps": RATE_MBPS,
            "frame_capacity": CAPACITY,
            "consumer_delay_ms": CONSUMER_DELAY_MS,
            "consumer_wait": CONSUMER_WAIT,
            "display_refresh_hz": REFRESH_HZ,
            "packets": PACKETS,
            "dashboard": {
                "requests": len(latencies),
                "errors": sum(1 for v in latencies if v < 0),
                "request_latency_ms_p50": round(sorted(ok_lat)[len(ok_lat) // 2] * 1000.0, 3) if ok_lat else None,
                "request_latency_ms_max": round(max(ok_lat) * 1000.0, 3) if ok_lat else None,
            },
            "cpu": {
                "machine_busy_fraction": machine,
                "process_cpu_cores": proc,
            },
            "commit": code_stamp(),
            "finished_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        })
        write_json(path, result)
        udp += 1
        http += 1
        if result.get("valid"):
            print(
                f"    stale p95 {result['latency']['staleness_p95_ms']} ms | "
                f"discards {result['discard']['frame_dropped']} | "
                f"polls {result['dashboard']['requests']}",
                flush=True,
            )
        else:
            print(f"    INVALID {result.get('sender_error')}", flush=True)
    meta = __import__("json").loads((OUT / "metadata.json").read_text(encoding="utf-8"))
    meta["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    meta["raw_files"] = len(list(RAW.glob("*.json")))
    write_json(OUT / "metadata.json", meta)
    print(f"E3 raw files: {meta['raw_files']}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
