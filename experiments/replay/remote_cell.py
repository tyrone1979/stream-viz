"""One receiver cell. The sender is another process, often on another host.

The process binds UDP on 0.0.0.0, writes a ready file, and stops when the
stop file appears. It does not load a recording; the sender does.
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
import time
import urllib.request
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from experiments.replay.session import CONSUMER_WAIT, host_info  # noqa: E402
from experiments.replay.trace import tracing_factory  # noqa: E402
from src.pipeline import PipelineConfig, StreamPipeline  # noqa: E402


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


def main() -> int:
    parser = argparse.ArgumentParser(description="Receive one UDP cell")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--policy", required=True)
    parser.add_argument("--capacity", type=int, default=8)
    parser.add_argument("--ready", required=True)
    parser.add_argument("--stop", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--record-seqs", action="store_true")
    parser.add_argument("--http-port", type=int, default=0)
    parser.add_argument("--poll-hz", type=float, default=0.0)
    args = parser.parse_args()
    ready = Path(args.ready)
    stop = Path(args.stop)
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    if stop.exists():
        stop.unlink()
    cfg = PipelineConfig(
        host="0.0.0.0",
        port=args.port,
        frame_capacity=args.capacity,
        overflow_policy=args.policy,
        refresh_hz=50.0,
        consumer_delay_ms=20.0,
        archive_audio=False,
        output_dir=output.parent / "work" / output.stem,
        enable_display=False,
    )

    def factory(pipeline):
        drain = tracing_factory(pipeline)
        drain.record_seqs = args.record_seqs
        return drain

    pipeline = StreamPipeline(cfg, display_factory=factory).start()
    poll_stop = threading.Event()
    latencies: list[float] = []
    poll_thread = None
    server = None
    if args.http_port:
        from src.gui import StreamVizApp, StreamVizServer
        app = StreamVizApp(udp_port=args.port, output_dir=cfg.output_dir)
        app.pipeline = pipeline
        server = StreamVizServer(("127.0.0.1", args.http_port), app)
        threading.Thread(target=server.serve_forever, name="split-http", daemon=True).start()
        if args.poll_hz > 0:
            url = f"http://127.0.0.1:{args.http_port}/api/state"
            poll_thread = threading.Thread(
                target=_poll, args=(url, args.poll_hz, poll_stop, latencies), daemon=True,
            )
            poll_thread.start()
    ready.write_text("ready\n", encoding="ascii")
    # The sender may spend tens of seconds encoding a long recording before
    # the first datagram. The wait covers that, not an extra measurement window.
    deadline = time.perf_counter() + 600.0
    while time.perf_counter() < deadline and not stop.is_file():
        time.sleep(0.1)
    poll_stop.set()
    if poll_thread is not None:
        poll_thread.join(timeout=2)
    pipeline.stop()
    if server is not None:
        server.shutdown()
    report = pipeline.report()
    ticks = list(getattr(pipeline.display, "ticks", []))
    payload = {
        "report": report,
        "ticks": ticks,
        "shutdown_seqs": list(getattr(pipeline.display, "shutdown_seqs", [])),
        "poll_latencies_s": latencies,
        "host": host_info(),
        "policy": args.policy,
        "consumer_wait": CONSUMER_WAIT,
        "port": args.port,
        "finished_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }
    output.write_text(json.dumps(payload), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
