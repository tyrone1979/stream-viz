"""Drive the fault and lag campaigns from a workstation.

    python scripts/faults/orchestrate.py scripts/faults/faults.json
    python scripts/faults/orchestrate.py scripts/faults/lag.json

Each run executes ``faultrun.py`` on the probe host.  When it reports the start
of offered load, ``fault.sh`` injects the fault on the host of the systems under
test, and the INJ/REV moments are translated onto the probe clock through the
local monotonic clock, so the hosts need no clock synchronisation.  Records land
in ``measurements/runs/<name>/`` with a ``fault`` block added.

Hosts are reached over SSH with keys or an agent; nothing is read from disk:

    SVPROBE_SUT_HOST    host of the systems under test (root, runs fault.sh)
    SVPROBE_PROBE_HOST  host of the probe (svprobe installed, faultrun.py copied)
    SVPROBE_SSH_USER    login on both hosts (default: root)
    SVPROBE_FAULT_SH    path of fault.sh on the SUT host (default: /opt/suts/fault.sh)
    SVPROBE_PROBE_DIR   directory holding faultrun.py on the probe host (default: /opt/svprobe)
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time

import paramiko

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
FAULT_SH = os.environ.get("SVPROBE_FAULT_SH", "/opt/suts/fault.sh")
PROBE_DIR = os.environ.get("SVPROBE_PROBE_DIR", "/opt/svprobe")
HEALTH_PORTS = (19092, 19093, 19094, 4222, 4223, 4224, 6379, 1883)


def connect(env: str) -> paramiko.SSHClient:
    host = os.environ[env]
    client = paramiko.SSHClient()
    client.load_system_host_keys()
    client.set_missing_host_key_policy(paramiko.WarningPolicy())
    client.connect(host, username=os.environ.get("SVPROBE_SSH_USER", "root"), timeout=20)
    return client


def fault_cmd(cfg: dict, kind: str, sut: str, leader_port) -> str | None:
    if kind == "none":
        return None
    f = cfg["faults"][kind]
    if kind == "crash":
        return f"bash {FAULT_SH} crash {f['targets'][sut]} {f['hold_s']}"
    if kind == "leader":
        n = (leader_port or 19092) - 19091
        return f"bash {FAULT_SH} crash kafka{n} {f['hold_s']}"
    if kind == "delay":
        return f"bash {FAULT_SH} delay {f['delay_ms']} {f['hold_s']}"
    if kind == "part":
        return f"bash {FAULT_SH} part {cfg['suts'][sut]['ports']} {f['hold_s']}"
    raise ValueError(kind)


def one_run(cfg: dict, sut_host, probe_host, out_dir: str, name: str, sut: str, kind: str,
            policy: str, rate: int) -> dict:
    s = cfg["suts"][sut]
    remote = f"runs/{cfg['name']}-tmp/{name}.json"
    args = [f"--sut {s['adapter']}", f"--address {s['address']}", f"--rate {rate}",
            f"--duration {cfg['duration_s']}", "--channels 4", f"--capacity {cfg['capacity']}",
            f"--policy {policy}", "--tick 0.02", f"--json-out {remote}"]
    args += [f"--option {o}" for o in s["options"]]
    if cfg.get("lag"):
        args.insert(0, "--lag")
    cmd = (f"cd {PROBE_DIR} && mkdir -p runs/{cfg['name']}-tmp && "
           "python3 -u faultrun.py " + " ".join(args))
    chan = probe_host.get_transport().open_session()
    chan.exec_command(cmd)
    meta: dict = {"kind": kind, "sut": sut, "policy": policy, "rate": rate}
    buf = b""
    l0 = t0 = None
    fault_thread = None
    deadline = time.monotonic() + 240

    def inject(leader_port):
        c = fault_cmd(cfg, kind, sut, leader_port)
        meta["command"] = c
        ch = sut_host.get_transport().open_session()
        ch.exec_command(c)
        fb = b""
        while True:
            data = ch.recv(4096)
            if not data:
                break
            fb += data
            while b"\n" in fb:
                line, fb = fb.split(b"\n", 1)
                tag = line.decode().strip()
                if tag in ("INJ", "REV"):
                    meta[tag.lower() + "_epoch"] = t0 + (time.monotonic() - l0)
        meta["fault_rc"] = ch.recv_exit_status()

    while not chan.exit_status_ready() or chan.recv_ready():
        if time.monotonic() > deadline:
            meta["timeout"] = True
            break
        if chan.recv_ready():
            buf += chan.recv(65536)
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                text = line.decode("utf-8", "replace")
                if text.startswith("LOAD_START") and l0 is None:
                    l0 = time.monotonic()
                    parts = text.split()
                    t0 = float(parts[1])
                    leader = None if parts[3] == "None" else int(parts[3])
                    meta["leader_port"] = leader
                    if kind != "none":
                        def later(lp=leader):
                            time.sleep(max(0.0, cfg["inject_at_s"] - (time.monotonic() - l0)))
                            inject(lp)
                        fault_thread = threading.Thread(target=later)
                        fault_thread.start()
        else:
            time.sleep(0.02)
    rc = chan.recv_exit_status()
    if fault_thread:
        fault_thread.join(timeout=120)
    local = os.path.join(out_dir, f"{name}.json")
    try:
        sftp = probe_host.open_sftp()
        sftp.get(f"{PROBE_DIR}/{remote}", local)
        sftp.close()
    except OSError as exc:
        print(f"  {name}: no record ({exc}); exit {rc}")
        return meta
    with open(local, encoding="utf-8") as f:
        rec = json.load(f)
    rec["fault"] = meta
    with open(local, "w", encoding="utf-8") as f:
        json.dump(rec, f, indent=1)
    fired = [c["name"] for c in rec.get("checks", []) if not c["passed"] and not c["advisory"]]
    print(f"  {name}: {rec.get('verdict')} loss={rec['metrics']['loss_rate']:.3f} "
          f"sysloss={rec['metrics']['system_loss']} fired={fired}", flush=True)
    return meta


def wait_healthy(sut_host, bind: str) -> None:
    ports = " ".join(str(p) for p in HEALTH_PORTS)
    for _ in range(3):
        _, out, _ = sut_host.exec_command(
            f"bash {FAULT_SH} clean >/dev/null; bad=; for p in {ports}; do "
            f"up=; for i in $(seq 1 300); do (exec 3<>/dev/tcp/{bind}/$p) 2>/dev/null && {{ up=1; break; }}; "
            "sleep 0.3; done; [ -n \"$up\" ] || bad=\"$bad $p\"; done; echo \"BAD:$bad\"",
            timeout=300)
        line = out.read().decode().strip().splitlines()[-1]
        if line == "BAD:":
            return
        print(f"  ports still down:{line[4:]}", flush=True)
    raise RuntimeError("systems under test did not recover")


def plan(cfg: dict) -> list[tuple[str, str, str, int]]:
    if "cells" in cfg:
        return [(kind, sut, cfg["policy"], cfg["rate"]) for kind, sut in cfg["cells"]]
    p = cfg["plan"]
    return [("none", p["sut"], policy, rate) for policy in p["policies"] for rate in p["rates"]]


def main() -> None:
    with open(sys.argv[1], encoding="utf-8") as f:
        cfg = json.load(f)
    out_dir = os.path.join(ROOT, "measurements", "runs", cfg["name"])
    os.makedirs(out_dir, exist_ok=True)
    bind = next(iter(cfg["suts"].values()))["address"].split(":")[0]
    sut_host, probe_host = connect("SVPROBE_SUT_HOST"), connect("SVPROBE_PROBE_HOST")
    try:
        for rep in range(cfg["repeats"]):
            for kind, sut, policy, rate in plan(cfg):
                name = f"{kind}-{sut}-{policy}-r{rate}-rep{rep}"
                if os.path.exists(os.path.join(out_dir, f"{name}.json")):
                    continue
                wait_healthy(sut_host, bind)
                one_run(cfg, sut_host, probe_host, out_dir, name, sut, kind, policy, rate)
                wait_healthy(sut_host, bind)
                if kind in ("leader", "crash"):
                    time.sleep(cfg.get("rejoin_wait_s", 45))
    finally:
        try:
            sut_host.exec_command(f"bash {FAULT_SH} clean")[1].read()
        except Exception:
            pass
        sut_host.close()
        probe_host.close()


if __name__ == "__main__":
    main()
