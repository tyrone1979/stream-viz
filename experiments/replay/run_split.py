"""Workstation sends, 172.17.19.239 receives.

Clock offset is measured over SSH before and after the batch. Absolute
staleness on this path includes that offset. The Dell loopback table is a
different host and is not rewritten.

The receiver root password is read from the environment variable
STREAMVIZ_REMOTE_PW or from a file path in STREAMVIZ_REMOTE_PW_FILE.
It is not stored in this repository.
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import statistics
import sys
import time
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from experiments.replay.load_ratio import rate_mbps_for_ratio  # noqa: E402
from src.open_dataset import ReplaySpec, average_packet_bytes, send_record  # noqa: E402

HOST = "172.17.19.239"
DATASETS = (
    "mitdb", "gwosc", "cwru", "chbmit", "sleepedf",
    "iris", "pamap2", "skab", "metropt", "ims",
)
POLICIES = ("drop_oldest", "drop_newest", "block", "unbounded")
MODES = (
    ("headless", 0.0),
    ("connected_idle", 0.0),
    ("poll_1hz", 1.0),
    ("poll_4hz", 4.0),
    ("poll_8hz", 8.0),
)
OUT = _ROOT / "measurements" / "ist" / "E5_split"


def _password() -> str:
    if os.environ.get("STREAMVIZ_REMOTE_PW"):
        return os.environ["STREAMVIZ_REMOTE_PW"]
    path = os.environ.get("STREAMVIZ_REMOTE_PW_FILE")
    if not path:
        raise SystemExit("set STREAMVIZ_REMOTE_PW_FILE")
    return Path(path).read_text(encoding="utf-8").strip()


def _client():
    import paramiko
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    client.connect(HOST, username="root", password=_password(), timeout=30)
    return client


def _exec(client, command: str, timeout: int = 20) -> tuple[int, str, str]:
    _stdin, stdout, stderr = client.exec_command(command, timeout=timeout)
    out = stdout.read().decode()
    err = stderr.read().decode()
    code = stdout.channel.recv_exit_status()
    return code, out, err


def _summarize(samples: list[float]) -> dict:
    return {
        "samples_s": [round(item, 6) for item in samples],
        "median_s": round(statistics.median(samples), 6),
        "sign": "positive means the receiver clock is ahead of the workstation",
    }


def _forward_offsets(client, repeats: int = 5) -> list[float]:
    """Workstation asks the receiver for its clock. One RTT per sample."""
    samples = []
    for _ in range(repeats):
        t1 = time.time()
        code, out, err = _exec(client, "date +%s.%N", timeout=15)
        t4 = time.time()
        if code != 0 or not out.strip():
            raise RuntimeError(err.strip() or "receiver date failed")
        samples.append(float(out.strip()) - (t1 + t4) / 2.0)
        time.sleep(0.2)
    return samples


def _reverse_offsets(client, repeats: int = 5) -> list[float]:
    """Receiver connects back and exchanges two timestamps."""
    route = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    route.connect((HOST, 22))
    local_ip = route.getsockname()[0]
    route.close()
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((local_ip, 0))
    server.listen(1)
    server.settimeout(8)
    port = server.getsockname()[1]
    samples = []
    try:
        for _ in range(repeats):
            command = (
                "python3 -c \"import socket,time; "
                f"s=socket.create_connection(('{local_ip}',{port}),5); "
                "t2=time.time(); s.sendall(b'R'); s.recv(1); t3=time.time(); "
                "s.sendall(('%.9f %.9f\\n' % (t2, t3)).encode()); s.close()\""
            )
            _stdin, stdout, _stderr = client.exec_command(command, timeout=15)
            conn, _addr = server.accept()
            try:
                t1 = time.time()
                conn.recv(1)
                conn.sendall(b"A")
                line = b""
                while b"\n" not in line:
                    chunk = conn.recv(64)
                    if not chunk:
                        break
                    line += chunk
                t4 = time.time()
            finally:
                conn.close()
            stdout.channel.recv_exit_status()
            t2_text, t3_text = line.decode().split()
            t2 = float(t2_text)
            t3 = float(t3_text)
            samples.append(((t2 - t1) + (t3 - t4)) / 2.0)
            time.sleep(0.2)
    finally:
        server.close()
    return samples


def _offsets(client, repeats: int = 5) -> dict:
    forward = _forward_offsets(client, repeats)
    reverse: dict = {}
    try:
        reverse = _summarize(_reverse_offsets(client, repeats))
    except (OSError, TimeoutError, ValueError, socket.timeout) as exc:
        reverse = {"error": f"{type(exc).__name__}: {exc}"}
    return {
        "receiver_minus_workstation_s": _summarize(forward),
        "receiver_initiated_s": reverse,
        "samples_s": [round(item, 6) for item in forward],
        "median_s": round(statistics.median(forward), 6),
    }


def _run_remote(client, remote_py: str, stop_remote: str, ready_remote: str) -> None:
    script = (
        "#!/bin/sh\ncd /root/stream-viz\n"
        f"nohup python3 -m experiments.replay.remote_cell {remote_py} "
        ">> /tmp/split_cell.log 2>&1 &\n"
    )
    sftp = client.open_sftp()
    with sftp.file("/tmp/split_launch.sh", "w") as handle:
        handle.write(script)
    sftp.close()
    _stdin, stdout, _stderr = client.exec_command("sh /tmp/split_launch.sh", timeout=20)
    stdout.channel.recv_exit_status()
    for _ in range(50):
        _stdin, stdout, _stderr = client.exec_command(f"test -f {ready_remote} && echo yes || echo no", timeout=15)
        if stdout.read().decode().strip() == "yes":
            return
        time.sleep(0.2)
    raise TimeoutError("receiver did not become ready")


def _cell(client, *, dataset, policy, port, rate, packets, output: Path, record_seqs: bool,
          http_port: int = 0, poll_hz: float = 0.0) -> dict:
    ready = f"/tmp/split_ready_{port}"
    stop = f"/tmp/split_stop_{port}"
    remote_out = f"/tmp/split_out_{port}.json"
    _exec(client, f"rm -f {ready} {stop} {remote_out}")
    args = (
        f"--port {port} --policy {policy} --ready {ready} --stop {stop} "
        f"--output {remote_out} --capacity 8"
    )
    if record_seqs:
        args += " --record-seqs"
    if http_port:
        args += f" --http-port {http_port} --poll-hz {poll_hz}"
    _run_remote(client, args, stop, ready)
    spec = ReplaySpec(
        host=HOST,
        port=port,
        duration_s=180.0,
        rate_mbps=rate,
        dataset=dataset,
        loop=True,
        max_packets=packets,
    )
    sender = send_record(spec)
    _exec(client, f"touch {stop}")
    payload = None
    for _ in range(50):
        time.sleep(0.2)
        try:
            sftp = client.open_sftp()
            with sftp.file(remote_out, "r") as handle:
                payload = json.loads(handle.read().decode("utf-8"))
            sftp.close()
            break
        except OSError:
            continue
    if payload is None:
        raise TimeoutError(f"no receiver output for {output.name}")
    report = payload["report"]
    flow = report["flow"]
    frame = report["buffers"]["frame"]
    source = report["buffers"]["source"]
    stale = report["staleness_ms"]
    sent = int(sender["sent_packets"])
    received = int(flow["udp_received"])
    frame_in = int(flow["parsed_by_type"]["spectrum"] + flow["parsed_by_type"]["waveform"])
    frame_out = (
        int(flow["delivered_to_consumer"]) + int(frame["dropped"])
        + int(flow["dropped_at_shutdown"]) + int(frame["occupancy"])
    )
    result = {
        "valid": frame_in == frame_out,
        "dataset": dataset,
        "policy": policy,
        "sender": sender,
        "conservation": {
            "sent": sent,
            "udp_received": received,
            "udp_loss": sent - received,
            "frame_buffer_in": frame_in,
            "frame_buffer_out": frame_out,
            "conservation_closed": frame_in == frame_out,
            "shutdown_discards": int(flow["dropped_at_shutdown"]),
        },
        "discard": {
            "frame_dropped": int(frame["dropped"]),
            "source_dropped": int(source["dropped"]),
            "frame_max_occupancy": int(frame.get("max_occupancy", 0)),
            "source_max_occupancy": int(source.get("max_occupancy", 0)),
        },
        "latency": {
            "staleness_p50_ms": stale["p50_ms"],
            "staleness_p95_ms": stale["p95_ms"],
            "staleness_max_ms": stale["max_ms"],
        },
        "ticks": payload.get("ticks") or [],
        "shutdown_seqs": payload.get("shutdown_seqs") or [],
        "poll_latencies_s": payload.get("poll_latencies_s") or [],
        "receiver_host": payload.get("host"),
        "consumer_wait": payload.get("consumer_wait"),
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result), encoding="utf-8")
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description="Split-host headline and polling batch")
    parser.add_argument("--phase", choices=("headline", "poll"), required=True)
    parser.add_argument("--only", default="")
    args = parser.parse_args()
    only = {item for item in args.only.split(",") if item}
    names = [name for name in DATASETS if not only or name in only]
    client = _client()
    sftp = client.open_sftp()
    for name in ("remote_cell.py", "trace.py", "session.py"):
        sftp.put(
            str(_ROOT / "experiments" / "replay" / name),
            "/root/stream-viz/experiments/replay/" + name,
        )
    sftp.close()
    code, out, err = _exec(
        client,
        "iptables -C INPUT -p udp --dport 31000:31999 -j ACCEPT 2>/dev/null || "
        "iptables -I INPUT -p udp --dport 31000:31999 -j ACCEPT",
    )
    if code != 0:
        raise RuntimeError(err.strip() or out.strip() or "could not open the UDP range")
    offset_path = OUT / f"{args.phase}_clock.json"
    OUT.mkdir(parents=True, exist_ok=True)
    before = _offsets(client)
    avg = average_packet_bytes(ReplaySpec(dataset="mitdb", max_packets=1))
    rate = rate_mbps_for_ratio(2.0, avg, 8, 50.0, 20.0) if args.phase == "headline" else 8.0
    port = 31000
    http = 18200
    if args.phase == "headline":
        cells = [(dataset, policy, rep) for dataset in names for policy in POLICIES for rep in range(1, 4)]
    else:
        cells = [(mode, hz, policy, rep) for mode, hz in MODES for policy in POLICIES for rep in range(1, 4)]
    print(f"{args.phase} cells {len(cells)} rate {rate:.3f}", flush=True)
    for index, cell in enumerate(cells, 1):
        if args.phase == "headline":
            dataset, policy, rep = cell
            path = OUT / "headline" / f"{dataset}_r2.00_c8_{policy}_rep{rep}.json"
            packets = 3000
            http_port = 0
            poll_hz = 0.0
            label = f"{dataset} {policy} rep {rep}"
        else:
            mode, poll_hz, policy, rep = cell
            dataset = "mitdb"
            path = OUT / "poll" / f"{mode}_{policy}_rep{rep}.json"
            packets = 6000
            http_port = 0 if mode == "headless" else http
            if mode == "connected_idle":
                poll_hz = 0.0
                http_port = http
            label = f"{mode} {policy} rep {rep}"
        if path.is_file():
            print(f"[{index}/{len(cells)}] skip {path.name}", flush=True)
            port += 1
            http += 1
            continue
        print(f"[{index}/{len(cells)}] {label}", flush=True)
        result = _cell(
            client, dataset=dataset, policy=policy, port=port, rate=rate, packets=packets,
            output=path, record_seqs=(dataset == "chbmit"), http_port=http_port, poll_hz=poll_hz,
        )
        print(
            f"    stale p95 {result['latency']['staleness_p95_ms']} "
            f"loss {result['conservation']['udp_loss']}",
            flush=True,
        )
        port += 1
        http += 1
    after = _offsets(client)
    offset_path.write_text(json.dumps({"before": before, "after": after, "rate_mbps": rate}, indent=2), encoding="utf-8")
    client.close()
    print("clock median before", before["median_s"], "after", after["median_s"], flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
