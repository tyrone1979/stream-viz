"""Local web UI: configure runs and campaigns, then read the report in a browser.

Standard library only, like the rest of the package: ``http.server`` serves one
page and a small JSON API, and the page talks to the same functions the command
line uses.  Nothing here changes how a run is measured; the UI is a front end for
:func:`streamviz_probe.runner.run`, :func:`streamviz_probe.campaign.build_specs`
and :func:`streamviz_probe.report.build_report`.

The server has no authentication and binds to 127.0.0.1 by default.  Binding it
elsewhere hands anyone who can reach the port the ability to start load against
whatever address the form accepts.
"""

from __future__ import annotations

import html
import json
import os
import re
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

from . import __version__
from .adapters import names as adapter_names
from .campaign import build_specs, load as load_campaign
from .report import build_report
from .runner import load_records, run
from .spec import LoadSpec, RunSpec, SinkSpec

POLICIES = ["drop_oldest", "drop_newest", "block", "unbounded"]
POLICY_LABELS = {"drop_oldest": "drop-oldest", "drop_newest": "drop-newest",
                 "block": "block", "unbounded": "capped-growth"}
MUTANTS = ["", "silent_drop", "duplicate", "reorder", "delay", "outage", "stale_view"]
DEFAULT_ADDRESS = {"kafka": ":9092", "nats": ":4222", "redis": ":6379",
                   "etcd": ":2379", "amqp": ":5672", "mqtt": ":1883",
                   "rocketmq": ":9876", "spark": ":9092", "flink": ":9092",
                   "loopback": ""}


def split_address(address: str) -> tuple[str, str]:
    """Return ``(host, port)`` from ``host:port``.  A bare ``:port`` has no host."""
    text = (address or "").strip()
    if not text:
        return "", ""
    if text.startswith("["):
        end = text.find("]")
        if end != -1:
            host = text[1:end]
            rest = text[end + 1:]
            port = rest[1:] if rest.startswith(":") else ""
            return host, port
    if text.startswith(":"):
        return "", text[1:]
    if text.count(":") == 1:
        host, port = text.split(":", 1)
        return host, port
    return text, ""


def replace_host(address: str, host: str) -> str:
    """Keep the port of ``address`` and point it at ``host``."""
    host = (host or "").strip()
    if not address or not host:
        return address
    _, port = split_address(address)
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    return f"{host}:{port}" if port else host


def campaign_targets(cfg: dict) -> list[dict]:
    """Systems and addresses declared by one campaign file."""
    out: list[dict] = []
    seen: set[tuple[str, str]] = set()
    entries = list(cfg.get("suts") or []) + list(cfg.get("runs") or [])
    for item in entries:
        name = item.get("name") or item.get("sut") or ""
        label = item.get("label") or name
        address = item.get("address") or ""
        key = (label, address)
        if not name or key in seen:
            continue
        seen.add(key)
        host, port = split_address(address)
        out.append({"sut": name, "label": label, "address": address,
                    "host": host, "port": port})
    return out


def _now() -> str:
    return time.strftime("%H:%M:%S")


def _safe_name(text: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "-", text)[:60] or "run"


class Registry:
    """In-memory jobs, plus the run directory they write into."""

    def __init__(self, runs_dir: str):
        self.runs_dir = os.path.abspath(runs_dir)
        self._jobs: dict[str, dict] = {}
        self._lock = threading.Lock()

    # -- jobs -------------------------------------------------------------
    def start(self, kind: str, target) -> dict:
        jid = uuid.uuid4().hex[:8]
        job = {"id": jid, "kind": kind, "status": "running", "started": _now(),
               "started_ts": time.time(), "progress": {"done": 0, "total": 1},
               "error": "", "result": None, "title": ""}
        with self._lock:
            self._jobs[jid] = job
        threading.Thread(target=target, args=(job,), name=f"job-{jid}", daemon=True).start()
        return job

    def get(self, jid: str) -> dict | None:
        with self._lock:
            job = self._jobs.get(jid)
        return job

    def list(self) -> list[dict]:
        with self._lock:
            jobs = list(self._jobs.values())
        return sorted(jobs, key=lambda j: -j["started_ts"])[:20]

    def _set(self, job: dict, **kw) -> None:
        with self._lock:
            job.update(kw)

    # -- a single run -----------------------------------------------------
    def run_one(self, job: dict, payload: dict) -> None:
        try:
            spec = _spec_from_payload(payload)
            job["title"] = spec.label or spec.slug()
            record = run(spec, adapter_options=payload.get("adapter_options") or None,
                         settle_s=float(payload.get("settle_s", 1.5)))
            out_dir = os.path.join(self.runs_dir, "ui")
            os.makedirs(out_dir, exist_ok=True)
            path = os.path.join(out_dir, f"{time.strftime('%Y%m%d-%H%M%S')}_{_safe_name(record['slug'])}.json")
            with open(path, "w", encoding="utf-8") as f:
                json.dump(record, f, indent=1, default=str)
            record["_file"] = os.path.basename(path)
            self._set(job, status="done", result=record, progress={"done": 1, "total": 1})
        except Exception as exc:  # the UI must show the failure, not die
            self._set(job, status="error", error=f"{type(exc).__name__}: {exc}")

    # -- a campaign -------------------------------------------------------
    def run_campaign(self, job: dict, cfg_path: str, overrides: dict | None,
                     out_name: str | None, host: str = "") -> None:
        try:
            cfg = load_campaign(cfg_path)
            specs = build_specs(cfg, overrides or {})
            host = (host or "").strip()
            if host:
                for spec in specs:
                    spec.address = replace_host(spec.address, host)
            name = out_name or os.path.splitext(os.path.basename(cfg_path))[0]
            out_dir = os.path.join(self.runs_dir, name)
            os.makedirs(out_dir, exist_ok=True)
            job["title"] = f"{name} ({len(specs)} runs)"
            job["progress"] = {"done": 0, "total": len(specs)}
            index = []
            for i, spec in enumerate(specs, 1):
                try:
                    rec = run(spec)
                except Exception as exc:
                    rec = {"spec": spec.to_json(), "status": "error",
                           "error": f"{type(exc).__name__}: {exc}", "slug": spec.slug()}
                fname = f"{i:03d}_{rec['slug']}.json"
                with open(os.path.join(out_dir, fname), "w", encoding="utf-8") as f:
                    json.dump(rec, f, indent=1, default=str)
                m = rec.get("metrics", {})
                index.append({"file": fname, "sut": spec.sut, "verdict": rec.get("verdict"),
                              "p95_staleness_ms": m.get("p95_staleness_ms"),
                              "loss_rate": m.get("loss_rate")})
                job["progress"] = {"done": i, "total": len(specs)}
            with open(os.path.join(out_dir, "index.json"), "w", encoding="utf-8") as f:
                json.dump(index, f, indent=2)
            self._set(job, status="done", result={"dir": out_dir, "runs": len(specs)})
        except Exception as exc:
            self._set(job, status="error", error=f"{type(exc).__name__}: {exc}")


def _spec_from_payload(p: dict) -> RunSpec:
    load = LoadSpec(
        duration_s=float(p.get("duration_s", 6)),
        rate=float(p.get("rate", 200)),
        channels=int(p.get("channels", 4)),
        burst_factor=float(p.get("burst_factor", 1.0)),
        burst_period_s=float(p.get("burst_period_s", 3.0)),
        burst_on_s=float(p.get("burst_on_s", 0.9)),
        outage_at_s=float(p.get("outage_at_s", -1.0)),
        outage_s=float(p.get("outage_s", 0.0)),
        tail_s=float(p.get("tail_s", 2.0)),
        tail_rate=float(p.get("tail_rate", 20.0)),
        payload_bytes=int(p.get("payload_bytes", 32)),
        dataset_path=str(p.get("dataset_path") or ""),
        dataset_format=str(p.get("dataset_format") or "auto"),
        dataset_options=p.get("dataset_options") or {},
    )
    sink = SinkSpec(capacity=int(p.get("capacity", 8)),
                    policy=p.get("policy", "drop_oldest"),
                    tick_s=float(p.get("tick_s", 0.020)))
    return RunSpec(
        sut=p.get("sut", "loopback"),
        address=p.get("address", ""),
        load=load,
        sink=sink,
        sla_p95_staleness_ms=float(p.get("sla_p95_staleness_ms", 50)),
        sla_p99_latency_ms=float(p.get("sla_p99_latency_ms", 200)),
        recovery_budget_s=float(p.get("recovery_budget_s", 2.0)),
        sla_max_freeze_s=float(p.get("sla_max_freeze_s", 1.0)),
        enforce_sla=bool(p.get("enforce_sla", True)),
        expect_no_system_loss=bool(p.get("expect_no_system_loss", True)),
        label=p.get("label", ""),
        mutant=p.get("mutant", ""),
        options=p.get("options") or {},
    )


# ---------------------------------------------------------------------------
# markdown -> html, enough of it for the report this tool writes
# ---------------------------------------------------------------------------

def _inline(text: str) -> str:
    text = html.escape(text, quote=False)
    text = re.sub(r"`([^`]+)`", r"<code>\1</code>", text)
    text = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", text)
    text = re.sub(r"\*([^*]+)\*", r"<em>\1</em>", text)
    return text


def md_to_html(md: str, asset_prefix: str = "/files/") -> str:
    out: list[str] = []
    lines = md.splitlines()
    i = 0
    while i < len(lines):
        line = lines[i]
        stripped = line.strip()
        if not stripped:
            i += 1
            continue
        if stripped.startswith("```"):
            i += 1
            block = []
            while i < len(lines) and not lines[i].strip().startswith("```"):
                block.append(html.escape(lines[i]))
                i += 1
            i += 1
            out.append("<pre>" + "\n".join(block) + "</pre>")
            continue
        m = re.match(r"^(#{1,4})\s+(.*)$", stripped)
        if m:
            level = len(m.group(1))
            out.append(f"<h{level}>{_inline(m.group(2))}</h{level}>")
            i += 1
            continue
        if stripped.startswith("|"):
            rows = []
            while i < len(lines) and lines[i].strip().startswith("|"):
                rows.append([c.strip() for c in lines[i].strip().strip("|").split("|")])
                i += 1
            if len(rows) >= 2:
                head, body = rows[0], [r for r in rows[1:] if not set("".join(r)) <= set("-: ")]
                out.append("<table><thead><tr>" +
                           "".join(f"<th>{_inline(c)}</th>" for c in head) +
                           "</tr></thead><tbody>" +
                           "".join("<tr>" + "".join(f"<td>{_inline(c)}</td>" for c in r) + "</tr>"
                                   for r in body) +
                           "</tbody></table>")
            continue
        m = re.match(r"^!\[([^\]]*)\]\(([^)]+)\)$", stripped)
        if m:
            alt, src = m.group(1), m.group(2)
            src = asset_prefix + src.lstrip("./")
            out.append(f'<figure><img src="{html.escape(src)}" alt="{html.escape(alt)}">'
                       f"<figcaption>{_inline(alt)}</figcaption></figure>")
            i += 1
            continue
        if re.match(r"^[-*]\s+", stripped):
            items = []
            while i < len(lines) and re.match(r"^[-*]\s+", lines[i].strip()):
                items.append(_inline(re.sub(r"^[-*]\s+", "", lines[i].strip())))
                i += 1
            out.append("<ul>" + "".join(f"<li>{x}</li>" for x in items) + "</ul>")
            continue
        if re.match(r"^\d+\.\s+", stripped):
            items = []
            while i < len(lines) and re.match(r"^\d+\.\s+", lines[i].strip()):
                items.append(_inline(re.sub(r"^\d+\.\s+", "", lines[i].strip())))
                i += 1
            out.append("<ol>" + "".join(f"<li>{x}</li>" for x in items) + "</ol>")
            continue
        para = [stripped]
        i += 1
        while i < len(lines) and lines[i].strip() and not re.match(
                r"^(#{1,4}\s|\||```|[-*]\s|\d+\.\s|!\[)", lines[i].strip()):
            para.append(lines[i].strip())
            i += 1
        out.append("<p>" + _inline(" ".join(para)) + "</p>")
    return "\n".join(out)


# ---------------------------------------------------------------------------
# request handler
# ---------------------------------------------------------------------------

class Handler(BaseHTTPRequestHandler):
    server_version = f"svprobe-ui/{__version__}"
    registry: Registry = None  # type: ignore[assignment]
    campaigns_dir: str = ""
    report_dir: str = ""

    def log_message(self, fmt, *args):  # keep the console for the tool's own output
        pass

    # -- helpers ----------------------------------------------------------
    def _send(self, code: int, body: bytes, ctype: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except BrokenPipeError:
            pass

    def _json(self, obj, code: int = 200) -> None:
        self._send(code, json.dumps(obj, default=str).encode("utf-8"),
                   "application/json; charset=utf-8")

    def _body(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if not length:
            return {}
        try:
            return json.loads(self.rfile.read(length).decode("utf-8"))
        except Exception:
            return {}

    # -- routes -----------------------------------------------------------
    def do_GET(self) -> None:
        url = urlparse(self.path)
        path, qs = url.path, parse_qs(url.query)
        if path in ("/", "/index.html"):
            page = PAGE.replace("__VERSION__", __version__)
            self._send(200, page.encode("utf-8"), "text/html; charset=utf-8")
            return
        if path == "/api/state":
            self._json(self._state())
            return
        if path == "/api/jobs":
            self._json([_job_view(j) for j in self.registry.list()])
            return
        if path == "/api/job":
            job = self.registry.get((qs.get("id") or [""])[0])
            if not job:
                self._json({"error": "unknown job"}, 404)
                return
            self._json(_job_view(job))
            return
        if path == "/api/records":
            dirs = [d for d in (qs.get("dirs") or []) if d]
            self._json(self._records(dirs))
            return
        if path.startswith("/files/"):
            self._serve_file(unquote(path[len("/files/"):]))
            return
        self._json({"error": "not found"}, 404)

    def do_POST(self) -> None:
        url = urlparse(self.path)
        body = self._body()
        if url.path == "/api/dataset/inspect":
            from .datasets import DatasetError, recognize
            path = str(body.get("path") or "").strip()
            if not path:
                self._json({"error": "recording path is empty"}, 400)
                return
            try:
                info = recognize(path, body.get("format") or "auto",
                                 body.get("options") or {})
            except (DatasetError, OSError, ValueError) as exc:
                self._json({"error": str(exc)}, 400)
                return
            self._json(info.as_dict())
            return
        if url.path == "/api/run":
            payload = body or {}
            job = self.registry.start("run", lambda j: self.registry.run_one(j, payload))
            self._json(_job_view(job))
            return
        if url.path == "/api/campaign":
            cfg = body.get("config") or ""
            if not os.path.isabs(cfg):
                cfg = os.path.join(self.campaigns_dir, os.path.basename(cfg))
            if not os.path.isfile(cfg):
                self._json({"error": f"no such campaign file: {cfg}"}, 400)
                return
            overrides = body.get("overrides") or {}
            out_name = body.get("out") or None
            host = (body.get("host") or "").strip()
            job = self.registry.start(
                "campaign",
                lambda j: self.registry.run_campaign(j, cfg, overrides, out_name, host))
            self._json(_job_view(job))
            return
        if url.path == "/api/report":
            dirs = body.get("dirs") or []
            dirs = [os.path.join(self.registry.runs_dir, d) if not os.path.isabs(d) else d
                    for d in dirs]
            dirs = [d for d in dirs if os.path.isdir(d)]
            if not dirs:
                self._json({"error": "no run directory selected"}, 400)
                return
            try:
                md_path = build_report(dirs, self.report_dir,
                                       title=body.get("title") or "StreamViz probe report")
                with open(md_path, "r", encoding="utf-8") as f:
                    md = f.read()
                figs = os.path.join(self.report_dir, "figures")
                have_figures = os.path.isdir(figs) and any(
                    fn.endswith(".png") for fn in os.listdir(figs))
                self._json({"markdown": md, "html": md_to_html(md),
                            "path": md_path,
                            "warnings": [] if have_figures else ["no_figures"]})
            except Exception as exc:
                self._json({"error": f"{type(exc).__name__}: {exc}"}, 500)
            return
        self._json({"error": "not found"}, 404)

    # -- data -------------------------------------------------------------
    def _state(self) -> dict:
        adapters = []
        for name in adapter_names():
            item = {"name": name, "address": DEFAULT_ADDRESS.get(name, ""),
                    "requires": [], "available": True, "note": ""}
            try:
                from .adapters import get as get_adapter
                cls = get_adapter(name)
                item["requires"] = list(cls.requires)
                if cls.requires:
                    __import__(cls.requires[0])
            except Exception as exc:
                item["available"] = False
                item["note"] = str(exc)[:160]
            adapters.append(item)
        campaigns = []
        targets: list[dict] = []
        hosts: list[str] = []
        if os.path.isdir(self.campaigns_dir):
            for fn in sorted(os.listdir(self.campaigns_dir)):
                if not fn.endswith(".json"):
                    continue
                try:
                    cfg = load_campaign(os.path.join(self.campaigns_dir, fn))
                    n = len(build_specs(cfg))
                    found = campaign_targets(cfg)
                    campaigns.append({"file": fn, "name": cfg.get("name", fn),
                                      "comment": cfg.get("comment", ""), "runs": n,
                                      "targets": found})
                    for item in found:
                        if item["host"] and item["host"] not in hosts:
                            hosts.append(item["host"])
                        if item["port"]:
                            targets.append(item)
                except Exception as exc:
                    campaigns.append({"file": fn, "name": fn, "comment": str(exc)[:120],
                                      "runs": 0, "targets": []})
        return {"version": __version__, "runs_dir": self.registry.runs_dir,
                "adapters": adapters, "campaigns": campaigns, "mutants": MUTANTS,
                "policies": [{"value": p, "label": POLICY_LABELS[p]} for p in POLICIES],
                "hosts": hosts, "default_host": hosts[0] if hosts else "",
                "targets": targets,
                "jobs": [_job_view(j) for j in self.registry.list()]}

    def _records(self, dirs: list[str]) -> dict:
        dirs = dirs or self._run_dirs()
        out = {"dirs": [], "rows": []}
        for d in dirs:
            path = d if os.path.isabs(d) else os.path.join(self.registry.runs_dir, d)
            if not os.path.isdir(path):
                continue
            try:
                recs = load_records(path)
            except Exception:
                continue
            ok = [r for r in recs if r.get("status") == "ok"]
            out["dirs"].append({"dir": os.path.relpath(path, self.registry.runs_dir),
                                "runs": len(recs),
                                "pass": sum(1 for r in ok if r.get("verdict") == "PASS"),
                                "fail": sum(1 for r in ok if r.get("verdict") == "FAIL")})
            for r in ok[:400]:
                spec, m = r["spec"], r.get("metrics", {})
                out["rows"].append({
                    "dir": os.path.relpath(path, self.registry.runs_dir),
                    "label": spec.get("label") or spec["sut"],
                    "sut": spec["sut"], "policy": spec["sink"]["policy"],
                    "capacity": spec["sink"]["capacity"], "rate": spec["load"]["rate"],
                    "mutant": spec.get("mutant", ""),
                    "verdict": r.get("verdict"),
                    "p95": m.get("p95_staleness_ms"), "p99": m.get("p99_latency_ms"),
                    "loss": round(100 * (m.get("loss_rate") or 0), 1),
                    "system_loss": m.get("system_loss"),
                })
        return out

    def _run_dirs(self) -> list[str]:
        root = self.registry.runs_dir
        if not os.path.isdir(root):
            return []
        return [d for d in sorted(os.listdir(root), key=lambda s: (s == "ui", s))
                if os.path.isdir(os.path.join(root, d)) and not d.startswith("_")]

    def _serve_file(self, rel: str) -> None:
        base = os.path.abspath(self.report_dir)
        target = os.path.abspath(os.path.join(base, rel))
        if not target.startswith(base + os.sep) or not os.path.isfile(target):
            self._json({"error": "not found"}, 404)
            return
        ctype = "image/png" if target.endswith(".png") else "application/octet-stream"
        with open(target, "rb") as f:
            self._send(200, f.read(), ctype)


def _job_view(job: dict) -> dict:
    view = {k: v for k, v in job.items() if k != "result"}
    if job["kind"] == "run" and job.get("result"):
        rec = job["result"]
        view["verdict"] = rec.get("verdict")
        view["record"] = rec
    elif job.get("result"):
        view["result"] = job["result"]
    return view


def serve(host: str = "127.0.0.1", port: int = 8765, runs_dir: str = "runs",
          campaigns_dir: str | None = None, report_dir: str | None = None,
          quiet: bool = False) -> ThreadingHTTPServer:
    """Build (but do not start) the UI server.  ``port=0`` picks a free port."""
    registry = Registry(runs_dir)
    Handler.registry = registry
    Handler.campaigns_dir = os.path.abspath(campaigns_dir or "campaigns")
    Handler.report_dir = os.path.abspath(report_dir or os.path.join(registry.runs_dir, "_report"))
    os.makedirs(Handler.report_dir, exist_ok=True)
    httpd = ThreadingHTTPServer((host, port), Handler)
    httpd.daemon_threads = True
    if not quiet:
        print(f"svprobe ui  http://{host}:{httpd.server_address[1]}/")
        print(f"  runs      {registry.runs_dir}")
        print(f"  campaigns {Handler.campaigns_dir}")
        print(f"  report    {Handler.report_dir}")
    return httpd


PAGE = """<!doctype html>
<html lang="zh"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>streamviz-probe</title>
<style>
:root{--bg:#f6f7f9;--card:#fff;--ink:#1b1f24;--muted:#6b7280;--line:#e3e6eb;
--ok:#1a7f4b;--bad:#b3261e;--warn:#9a6700;--accent:#2f5bea}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--ink);font:14px/1.5 -apple-system,
BlinkMacSystemFont,"Segoe UI","Noto Sans SC",sans-serif}
header{background:#101418;color:#fff;padding:14px 22px;display:flex;gap:18px;
align-items:baseline;flex-wrap:wrap}
header b{font-size:16px;letter-spacing:.2px}
header span{color:#9aa4b2;font-size:12px}
header .spacer{flex:1}
header button{background:#232a33;color:#dfe6ef;border:0;border-radius:6px;
padding:6px 10px;font-size:12px;cursor:pointer}
nav{display:flex;gap:4px;padding:10px 22px 0;background:var(--bg);flex-wrap:wrap}
nav button{background:transparent;border:0;border-bottom:2px solid transparent;
padding:9px 14px;font-size:14px;color:var(--muted);cursor:pointer}
nav button.on{color:var(--ink);border-color:var(--accent);font-weight:600}
main{padding:14px 22px 60px;max-width:1240px}
section{display:none}section.on{display:block}
.card{background:var(--card);border:1px solid var(--line);border-radius:10px;
padding:16px 18px;margin-bottom:14px}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(190px,1fr));gap:12px 16px}
label{display:block;font-size:12px;color:var(--muted);margin-bottom:4px}
input,select{width:100%;padding:7px 9px;border:1px solid var(--line);border-radius:7px;
background:#fff;font:inherit}
input[type=checkbox]{width:auto}
button.primary{background:var(--accent);color:#fff;border:0;border-radius:8px;
padding:9px 18px;font-size:14px;cursor:pointer}
button.primary:disabled{background:#9aa9d8;cursor:default}
button.ghost{background:#fff;border:1px solid var(--line);border-radius:8px;padding:7px 12px;
cursor:pointer;font:inherit}
h2{font-size:15px;margin:0 0 12px}h3{font-size:13px;margin:18px 0 8px;color:var(--muted);
text-transform:uppercase;letter-spacing:.4px}
.verdict{display:inline-block;padding:3px 10px;border-radius:999px;font-weight:600;font-size:13px}
.v-pass{background:#e5f4ea;color:var(--ok)}.v-fail{background:#fdeceb;color:var(--bad)}
.tiles{display:grid;grid-template-columns:repeat(auto-fill,minmax(140px,1fr));gap:10px;margin:12px 0}
.tile{background:#fafbfc;border:1px solid var(--line);border-radius:8px;padding:10px 12px}
.tile b{display:block;font-size:19px;font-weight:600}
.tile span{font-size:11px;color:var(--muted)}
table{width:100%;border-collapse:collapse;font-size:13px}
th,td{text-align:left;padding:6px 8px;border-bottom:1px solid var(--line);vertical-align:top}
th{font-size:11px;color:var(--muted);text-transform:uppercase;letter-spacing:.3px}
td.num{text-align:right;font-variant-numeric:tabular-nums}
code{background:#f1f3f6;border-radius:4px;padding:1px 5px;font-size:12px}
pre{background:#0f1318;color:#d6e2ee;padding:12px;border-radius:8px;overflow:auto;
font-size:12px}
.ok{color:var(--ok)}.bad{color:var(--bad)}.adv{color:var(--warn)}
.bar{height:8px;background:#e9ecf1;border-radius:99px;overflow:hidden;margin:6px 0 2px}
.bar i{display:block;height:100%;background:var(--accent);width:0}
.muted{color:var(--muted);font-size:12px}
.camp{display:flex;gap:14px;align-items:flex-start;justify-content:space-between;
padding:10px 0;border-bottom:1px solid var(--line)}
.targets{margin-top:6px;font-size:12px;color:var(--muted);line-height:1.6}
.targets code{margin-right:4px}
.camp:last-child{border-bottom:0}
.pick{display:flex;gap:8px;align-items:center;font-size:13px;padding:4px 0}
#reportPane img{max-width:100%;border:1px solid var(--line);border-radius:6px}
#reportPane table{margin:10px 0}
#reportPane h1{font-size:20px}#reportPane h2{font-size:16px;margin-top:22px}
#reportPane figure{margin:14px 0}
#reportPane figcaption{font-size:12px;color:var(--muted)}
details summary{cursor:pointer;color:var(--muted);font-size:12px}
.err{background:#fdeceb;color:var(--bad);padding:10px 12px;border-radius:8px}
.warn{background:#fff7e6;color:#8a5a00;padding:10px 12px;border-radius:8px;
  border:1px solid #f0d9a8;font-size:13px;margin-bottom:14px;line-height:1.5}
</style></head><body>
<header>
  <b>streamviz-probe</b><span id="ver">v__VERSION__</span>
  <span id="runsdir"></span>
  <span class="spacer"></span>
  <button id="lang">EN</button>
</header>
<nav>
  <button class="on" data-tab="run" data-t="tabRun">单次运行</button>
  <button data-tab="camp" data-t="tabCamp">战役</button>
  <button data-tab="rec" data-t="tabRec">记录</button>
  <button data-tab="rep" data-t="tabRep">报告</button>
</nav>
<main>
<div class="card">
  <h2 data-t="hostTitle">测试主机</h2>
  <div class="grid">
    <div><label data-t="host">主机 IP</label><input id="host" placeholder="172.17.19.239"></div>
    <div><label data-t="port">端口</label><input id="port" placeholder="19092"></div>
    <div><label data-t="addr">连接地址 host:port</label><input id="address" readonly></div>
  </div>
  <p class="muted" id="hostHint" data-t="hostHint">单次运行和战役都使用这里的主机 IP。端口随所选系统变化，战役保留各系统自己的端口。</p>
</div>
<div class="card">
  <h2 data-t="dsTitle">数据集</h2>
  <div class="grid">
    <div><label data-t="dsPath">记录路径</label><input id="dataset_path" placeholder="D:\\data\\100.hea"></div>
    <div><label data-t="dsFmt">格式</label><select id="dataset_format"></select></div>
    <div><label data-t="dsDelim">分隔符（可空）</label><input id="dataset_delimiter" placeholder=","></div>
    <div><label data-t="dsCols">通道列（可空，逗号分隔）</label><input id="dataset_columns" placeholder="MLII,V5"></div>
    <div><label data-t="dsRate">记录采样率 Hz（可空）</label><input id="dataset_rate" type="number" step="any"></div>
  </div>
  <div style="margin-top:12px;display:flex;gap:10px;align-items:center;flex-wrap:wrap">
    <button class="ghost" id="inspectDs" data-t="dsInspect">识别格式</button>
    <label class="pick"><input type="checkbox" id="dataset_use_rate"><span data-t="dsUseRate">用记录采样率作为投放速率</span></label>
  </div>
  <p class="muted" id="datasetHint" data-t="dsHint">留空则发送合成负载。识别后仍可改格式和通道；运行时按识别结果循环读取样本，探针自己写序号和时间戳。</p>
  <pre id="datasetPreview" style="display:none;margin-top:10px"></pre>
</div>
<section id="tab-run" class="on">
  <div class="card">
    <h2 data-t="runTitle">配置一次运行</h2>
    <div class="grid">
      <div><label data-t="sut">被测系统</label><select id="sut"></select></div>
      <div><label data-t="label">标签（可选）</label><input id="label" placeholder="prod-redis"></div>
      <div><label data-t="rate">投放速率 samples/s</label><input id="rate" type="number" value="200"></div>
      <div><label data-t="dur">主负载时长 s</label><input id="duration_s" type="number" value="6" step="1"></div>
      <div><label data-t="cap">视图缓冲容量</label><input id="capacity" type="number" value="8"></div>
      <div><label data-t="pol">缓冲策略</label><select id="policy"></select></div>
      <div><label data-t="tick">折叠周期 s</label><input id="tick_s" type="number" value="0.02" step="0.005"></div>
      <div><label data-t="mut">植入故障</label><select id="mutant"></select></div>
      <div><label data-t="p95">陈旧度预算 p95 ms</label><input id="sla_p95_staleness_ms" type="number" value="50"></div>
      <div><label data-t="p99">投递延迟预算 p99 ms</label><input id="sla_p99_latency_ms" type="number" value="200"></div>
      <div><label data-t="rec">恢复预算 s</label><input id="recovery_budget_s" type="number" value="2" step="0.5"></div>
      <div><label data-t="frz">视图冻结上限 s</label><input id="sla_max_freeze_s" type="number" value="1" step="0.5"></div>
    </div>
    <div style="margin-top:14px;display:flex;gap:18px;align-items:center;flex-wrap:wrap">
      <label class="pick"><input type="checkbox" id="enforce_sla" checked><span data-t="enf">延迟类判据参与判定</span></label>
      <label class="pick"><input type="checkbox" id="expect_no_system_loss" checked><span data-t="nsl">要求系统不丢帧（at-most-once 系统请取消）</span></label>
      <label class="pick"><input type="checkbox" id="burst"><span data-t="burst">突发负载（3× / 0.9s of 3s）</span></label>
      <span class="spacer"></span>
      <button class="primary" id="go" data-t="go">开始运行</button>
    </div>
    <p class="muted" id="hint"></p>
  </div>
  <div class="card" id="resultCard" style="display:none">
    <h2><span data-t="result">结果</span> <span id="jobTitle" class="muted"></span></h2>
    <div id="jobBody"></div>
  </div>
</section>

<section id="tab-camp">
  <div class="card">
    <h2 data-t="campaign">战役（campaigns）</h2>
    <p class="muted" data-t="campIntro">战役文件是 runs 的矩阵：系统 × 策略 × 容量 × 速率 × 重复次数。</p>
    <div id="campList"></div>
  </div>
  <div class="card" id="campCard" style="display:none">
    <h2><span data-t="progress">进度</span> <span id="campTitle" class="muted"></span></h2>
    <div class="bar"><i id="campBar"></i></div>
    <p class="muted" id="campText"></p>
  </div>
</section>

<section id="tab-rec">
  <div class="card">
    <h2><span data-t="records">记录</span></h2>
    <div id="dirPicks"></div>
    <div style="margin:12px 0;display:flex;gap:10px;align-items:center">
      <button class="ghost" id="loadRecs" data-t="load">读取记录</button>
      <input id="filter" data-ph="filter" placeholder="过滤：系统 / 名字" style="max-width:260px">
      <span class="muted" id="recCount"></span>
    </div>
    <div id="recTable"></div>
  </div>
</section>

<section id="tab-rep">
  <div class="card">
    <h2><span data-t="report">报告</span></h2>
    <p class="muted" data-t="repIntro">选择要纳入报告的运行目录；图表与表格都从记录重新生成。</p>
    <div id="repPicks"></div>
    <div style="margin:12px 0;display:flex;gap:10px;align-items:center">
      <button class="primary" id="genRep" data-t="gen">生成报告</button>
      <a id="dlMd" class="muted" style="display:none" download="report.md" data-t="dlMd">下载 Markdown</a>
    </div>
  </div>
  <div class="card" id="reportPane" style="display:none"></div>
</section>
</main>
<script>
const T = {
 zh:{tabRun:'单次运行',tabCamp:'战役',tabRec:'记录',tabRep:'报告',
  runTitle:'配置一次运行',filter:'过滤：系统 / 名字',dlMd:'下载 Markdown',
  ver:'版本',dsTitle:'数据集',dsPath:'记录路径',dsFmt:'格式',dsDelim:'分隔符（可空）',
  dsCols:'通道列（可空，逗号分隔）',dsRate:'记录采样率 Hz（可空）',dsInspect:'识别格式',
  dsUseRate:'用记录采样率作为投放速率',
  dsHint:'留空则发送合成负载。识别后仍可改格式和通道；运行时按识别结果循环读取样本，探针自己写序号和时间戳。',
  hostTitle:'测试主机',host:'主机 IP',port:'端口',
  hostHint:'单次运行和战役都使用这里的主机 IP。端口随所选系统变化，战役保留各系统自己的端口。',
  sut:'被测系统',addr:'连接地址 host:port',label:'标签（可选）',
  rate:'投放速率 samples/s',dur:'主负载时长 s',cap:'视图缓冲容量',pol:'缓冲策略',
  tick:'折叠周期 s',mut:'植入故障',p95:'陈旧度预算 p95 ms',p99:'投递延迟预算 p99 ms',
  rec:'恢复预算 s',frz:'视图冻结上限 s',enf:'延迟类判据参与判定',nsl:'要求系统不丢帧（at-most-once 系统请取消）',
  burst:'突发负载（3× / 0.9s of 3s）',go:'开始运行',result:'结果',
  campaign:'战役（campaigns）',campIntro:'战役文件是 runs 的矩阵：系统 × 策略 × 容量 × 速率 × 重复次数。',
  progress:'进度',records:'记录',load:'读取记录',report:'报告',
  repIntro:'选择要纳入报告的运行目录；图表与表格都从记录重新生成。',gen:'生成报告',
  start:'开始',running:'运行中…',done:'完成',failed:'失败',none:'（无）',
  checks:'判据',metrics:'指标',raw:'原始记录 JSON',pickDirs:'运行目录',
  no_figures:'本机没有 matplotlib，报告只有表格没有图；装 `pip install "streamviz-probe[report]"` 后再生成即可出图。'},
 en:{tabRun:'single run',tabCamp:'campaigns',tabRec:'records',tabRep:'report',
  runTitle:'configure one run',filter:'filter: system / name',dlMd:'download Markdown',
  ver:'version',dsTitle:'dataset',dsPath:'recording path',dsFmt:'format',
  dsDelim:'delimiter (optional)',dsCols:'channel columns (optional, comma separated)',
  dsRate:'recording sample rate, Hz (optional)',dsInspect:'recognise format',
  dsUseRate:'use the recording sample rate as the offered rate',
  dsHint:'Leave the path empty to send a synthetic payload. Recognition can still be overridden. A run loops over the samples; the probe writes the sequence number and the timestamps.',
  hostTitle:'test host',host:'host IP',port:'port',
  hostHint:'Single runs and campaigns use this host IP. The port follows the selected system; a campaign keeps each system on its own port.',
  sut:'system under test',addr:'connect address host:port',label:'label (optional)',
  rate:'offered rate, samples/s',dur:'main duration, s',cap:'view buffer capacity',pol:'buffer policy',
  tick:'fold period, s',mut:'planted fault',p95:'staleness budget p95, ms',p99:'delivery latency p99, ms',
  rec:'recovery budget, s',frz:'longest view freeze, s',enf:'latency checks decide the verdict',
  nsl:'require no frame lost by the system (uncheck for at-most-once)',
  burst:'bursty load (3x for 0.9s of every 3s)',go:'run it',result:'result',
  campaign:'campaigns',campIntro:'A campaign file is a matrix of runs: system x policy x capacity x rate x repeat.',
  progress:'progress',records:'records',load:'load records',report:'report',
  repIntro:'Pick the run directories to include; tables and figures are rebuilt from the records.',
  gen:'build report',start:'start',running:'running…',done:'done',failed:'failed',none:'(none)',
  checks:'checks',metrics:'metrics',raw:'raw record JSON',pickDirs:'run directories',
  no_figures:'matplotlib is not installed here, so the report has tables but no figures; install `pip install "streamviz-probe[report]"` and rebuild to get them.'}
};
let LANG='zh';
const $=id=>document.getElementById(id);
const el=(t,c,x)=>{const e=document.createElement(t);if(c)e.className=c;if(x!=null)e.textContent=x;return e};

function applyLang(){
  document.querySelectorAll('[data-t]').forEach(n=>{const k=n.dataset.t;if(T[LANG][k])n.textContent=T[LANG][k];});
  document.querySelectorAll('[data-ph]').forEach(n=>{const k=n.dataset.ph;if(T[LANG][k])n.placeholder=T[LANG][k];});
  $('lang').textContent = LANG==='zh' ? 'EN' : '中文';
  document.documentElement.lang = LANG==='zh'?'zh':'en';
}
async function api(path,opts){
  const r = await fetch(path,opts);
  if(!r.ok) throw new Error((await r.json().catch(()=>({error:r.statusText}))).error||r.statusText);
  return r.json();
}
let STATE=null;
function portFor(sut){
  const host=($('host').value||'').trim();
  const hit=(STATE.targets||[]).find(t=>t.sut===sut && t.port && (!host || t.host===host));
  if(hit) return hit.port;
  const addr=(STATE.adapters.find(a=>a.name===sut)||{}).address||'';
  return addr.startsWith(':') ? addr.slice(1) : '';
}
function syncAddress(){
  const host=($('host').value||'').trim();
  const port=($('port').value||'').trim();
  const loop=$('sut').value==='loopback';
  $('port').disabled=loop;
  if(loop){ $('address').value=''; return; }
  $('address').value = host && port ? host+':'+port : (host || (port?':'+port:''));
}
function fillSelects(){
  if(!$('host').value){
    $('host').value = localStorage.getItem('svprobe.host') || STATE.default_host || '';
  }
  const s=$('sut'); s.innerHTML='';
  STATE.adapters.forEach(a=>{
    const o=el('option',null,a.name + (a.available?'':' · not installed'));
    o.value=a.name; o.disabled=!a.available; s.appendChild(o);
  });
  s.onchange=()=>{ $('port').value = s.value==='loopback' ? '' : portFor(s.value); syncAddress(); };
  $('host').oninput=()=>{ localStorage.setItem('svprobe.host',$('host').value.trim()); syncAddress(); fillCampaigns(); };
  $('port').oninput=syncAddress;
  s.onchange();
  const p=$('policy'); p.innerHTML='';
  STATE.policies.forEach(x=>{const o=el('option',null,x.label);o.value=x.value;p.appendChild(o);});
  const m=$('mutant'); m.innerHTML='';
  STATE.mutants.forEach(v=>{const o=el('option',null,v||T[LANG].none);o.value=v;m.appendChild(o);});
  const fmtSel=$('dataset_format');
  if(fmtSel && !fmtSel.options.length){
    ['auto','delimited','json','jsonl','npy','wfdb','edf','hdf5','mat','mseed'].forEach(v=>{
      const o=el('option',null,v); o.value=v; fmtSel.appendChild(o);
    });
  }
}
function datasetOptions(){
  const opt={};
  const delim=$('dataset_delimiter').value;
  if(delim) opt.delimiter = delim==='\\t' ? '\t' : delim;
  const cols=$('dataset_columns').value.trim();
  if(cols) opt.columns = cols;
  const rate=$('dataset_rate').value.trim();
  if(rate) opt.sample_rate_hz = +rate;
  return opt;
}
async function inspectDataset(){
  const path=$('dataset_path').value.trim();
  if(!path){ $('datasetHint').textContent=T[LANG].dsHint; $('datasetPreview').style.display='none'; return; }
  try{
    const info=await api('/api/dataset/inspect',{method:'POST',headers:{'Content-Type':'application/json'},
      body:JSON.stringify({path, format:$('dataset_format').value, options:datasetOptions()})});
    $('dataset_format').value = info.format || 'auto';
    if(info.sample_rate_hz) $('dataset_rate').value = info.sample_rate_hz;
    if(info.columns && info.columns.length) $('dataset_columns').value = info.columns.join(',');
    if(info.delimiter) $('dataset_delimiter').value = info.delimiter==='\t' ? '\\t' : info.delimiter;
    const bits=[info.format, info.channels+' ch'];
    if(info.rows!=null) bits.push(info.rows+' rows');
    if(info.sample_rate_hz) bits.push(info.sample_rate_hz+' Hz');
    if(!info.readable) bits.push(info.missing||'not readable');
    $('datasetHint').textContent = bits.join(' · ');
    $('datasetPreview').style.display='block';
    $('datasetPreview').textContent = JSON.stringify({columns:info.columns, preview:info.preview, notes:info.notes}, null, 1);
    if($('dataset_use_rate').checked && info.sample_rate_hz) $('rate').value = info.sample_rate_hz;
  }catch(e){
    $('datasetHint').textContent = e.message;
    $('datasetPreview').style.display='none';
  }
}
function fmt(v,d){ if(v==null) return '—'; if(typeof v==='number') return v.toFixed(d==null?1:d); return String(v); }

async function startRun(){
  syncAddress();
  const payload={
    sut:$('sut').value, address:$('address').value.trim(), label:$('label').value.trim(),
    rate:+$('rate').value, duration_s:+$('duration_s').value, capacity:+$('capacity').value,
    policy:$('policy').value, tick_s:+$('tick_s').value, mutant:$('mutant').value,
    sla_p95_staleness_ms:+$('sla_p95_staleness_ms').value,
    sla_p99_latency_ms:+$('sla_p99_latency_ms').value,
    recovery_budget_s:+$('recovery_budget_s').value,
    sla_max_freeze_s:+$('sla_max_freeze_s').value,
    enforce_sla:$('enforce_sla').checked,
    expect_no_system_loss:$('expect_no_system_loss').checked,
    burst_factor:$('burst').checked?3:1,
    dataset_path:$('dataset_path').value.trim(),
    dataset_format:$('dataset_format').value || 'auto',
    dataset_options:datasetOptions()
  };
  if($('dataset_use_rate').checked && $('dataset_rate').value) payload.rate = +$('dataset_rate').value;
  $('go').disabled=true; $('hint').textContent=T[LANG].running;
  $('resultCard').style.display='block'; $('jobBody').innerHTML='';
  try{
    const job=await api('/api/run',{method:'POST',headers:{'Content-Type':'application/json'},
      body:JSON.stringify(payload)});
    pollJob(job.id);
  }catch(e){ $('hint').textContent=''; $('go').disabled=false;
    $('jobBody').innerHTML='<div class="err">'+e.message+'</div>'; }
}
async function pollJob(id){
  const j=await api('/api/job?id='+id);
  $('jobTitle').textContent=(j.title||'')+' · '+(j.kind==='campaign'?'campaign':'run');
  if(j.status==='running'){
    $('hint').textContent=T[LANG].running;
    if(j.kind==='campaign'){ showCampaign(j); }
    setTimeout(()=>pollJob(id),700); return;
  }
  $('go').disabled=false; $('hint').textContent='';
  if(j.status==='error'){ $('jobBody').innerHTML='<div class="err">'+j.error+'</div>'; return; }
  if(j.kind==='campaign'){ showCampaign(j); refreshRecords(); return; }
  renderRecord(j.record); refreshRecords();
}
function renderRecord(rec){
  if(!rec){ return; }
  if(rec.status==='error'){
    $('jobBody').innerHTML='<div class="err">'+(rec.error||'run failed')+'</div>';
    const d=el('details'); d.appendChild(el('summary',null,T[LANG].raw));
    d.appendChild(el('pre',null,JSON.stringify(rec,null,1)));
    $('jobBody').appendChild(d);
    return;
  }
  const m=rec.metrics||{}, c=rec.checks||[];
  const v=rec.verdict||'?';
  const head=el('div');
  head.innerHTML='<span class="verdict '+(v==='PASS'?'v-pass':'v-fail')+'">'+v+'</span>'+
    ' <span class="muted">'+(rec.spec.label||rec.slug||'')+'</span>';
  $('jobBody').appendChild(head);
  const tiles=el('div','tiles');
  [['p95 staleness',fmt(m.p95_staleness_ms)+' ms'],['p99 latency',fmt(m.p99_latency_ms)+' ms'],
   ['loss',fmt(100*(m.loss_rate||0))+' %'],['system loss',fmt(m.system_loss,0)],
   ['delivered',fmt(m.delivered,0)+' / '+fmt(m.produced,0)],['rho',fmt(m.rho,2)],
   ['folds',fmt(m.folds,0)],['achieved',fmt((rec.load||{}).achieved_rate)+' /s']
  ].forEach(([k,val])=>{const t=el('div','tile');t.appendChild(el('b',null,val));t.appendChild(el('span',null,k));tiles.appendChild(t);});
  $('jobBody').appendChild(tiles);
  const h=el('h3',null,T[LANG].checks); $('jobBody').appendChild(h);
  const tb=el('table'); tb.innerHTML='<thead><tr><th>check</th><th>value</th><th>limit</th><th>note</th></tr></thead>';
  const body=el('tbody');
  c.forEach(x=>{
    const tr=el('tr');
    const state=x.passed?'ok':(x.advisory?'adv':'bad');
    tr.innerHTML='<td><span class="'+state+'">'+(x.passed?'ok':(x.advisory?'advisory':'FAIL'))+
      '</span> <code>'+x.name+'</code></td><td class="num">'+fmt(x.value,2)+
      '</td><td class="num">'+fmt(x.limit,2)+'</td><td class="muted">'+(x.detail||'')+'</td>';
    body.appendChild(tr);
  });
  tb.appendChild(body); $('jobBody').appendChild(tb);
  const d=el('details'); d.appendChild(el('summary',null,T[LANG].raw));
  const pre=el('pre',null,JSON.stringify(rec,null,1)); d.appendChild(pre);
  $('jobBody').appendChild(d);
}
function showCampaign(j){
  $('campCard').style.display='block';
  $('campTitle').textContent=j.title||'';
  const p=j.progress||{done:0,total:1};
  $('campBar').style.width=(100*(p.done/(p.total||1)))+'%';
  $('campText').textContent=p.done+' / '+p.total+' · '+(j.status==='running'?T[LANG].running:(j.status==='done'?T[LANG].done:T[LANG].failed))+
    (j.error?(' · '+j.error):'')+(j.result?(' · '+j.result.dir):'');
}
async function startCampaign(file){
  const job=await api('/api/campaign',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({config:file, host:($('host').value||'').trim()})});
  $('campCard').style.display='block'; $('campBar').style.width='0%';
  pollJob(job.id);
}
function fillCampaigns(){
  const box=$('campList'); box.innerHTML='';
  if(!STATE.campaigns.length){ box.appendChild(el('p','muted',T[LANG].none)); return; }
  STATE.campaigns.forEach(c=>{
    const row=el('div','camp');
    const left=el('div');
    const shown=(c.targets||[]).filter(t=>t.address);
    const host=($('host').value||'').trim();
    const lines=shown.map(t=>{
      const addr=host && t.port ? host+':'+t.port : t.address;
      return t.label+' <code>'+addr+'</code>';
    }).join(' · ');
    left.innerHTML='<b>'+c.name+'</b> <span class="muted">'+c.runs+' runs</span><br><span class="muted">'+
      (c.comment||'')+'</span>'+(lines?'<div class="targets">'+lines+'</div>':'');
    const b=el('button','primary',T[LANG].start); b.onclick=()=>startCampaign(c.file);
    row.appendChild(left); row.appendChild(b); box.appendChild(row);
  });
}
function dirCheckboxes(container,idPrefix){
  container.innerHTML='';
  const dirs=(STATE.jobs||[]).length?null:null;
  api('/api/records?dirs=').then(res=>{
    res.dirs.forEach(d=>{
      const l=el('label','pick');
      const cb=el('input'); cb.type='checkbox'; cb.value=d.dir; cb.id=idPrefix+d.dir;
      if(['contract','overload'].includes(d.dir)) cb.checked=true;
      l.appendChild(cb);
      l.appendChild(el('span',null,d.dir+' · '+d.runs+' runs · PASS '+d.pass+' / FAIL '+d.fail));
      container.appendChild(l);
    });
    if(!res.dirs.length) container.appendChild(el('p','muted',T[LANG].none));
  });
}
async function refreshRecords(){
  const dirs=[...document.querySelectorAll('#dirPicks input:checked')].map(x=>x.value);
  const q=dirs.map(d=>'dirs='+encodeURIComponent(d)).join('&');
  const res=await api('/api/records'+(q?'?'+q:''));
  const filt=$('filter').value.trim().toLowerCase();
  const rows=res.rows.filter(r=>!filt||(r.label+' '+r.sut).toLowerCase().includes(filt));
  $('recCount').textContent=rows.length+' rows';
  const tb=el('table');
  tb.innerHTML='<thead><tr><th>system</th><th>policy</th><th>cap</th><th>rate</th>'+
    '<th>p95 ms</th><th>p99 ms</th><th>loss %</th><th>system loss</th><th>verdict</th></tr></thead>';
  const body=el('tbody');
  rows.slice(0,300).forEach(r=>{
    const tr=el('tr');
    tr.innerHTML='<td>'+r.label+(r.mutant?' <span class="muted">'+r.mutant+'</span>':'')+
      '</td><td>'+r.policy+'</td><td class="num">'+r.capacity+'</td><td class="num">'+r.rate+
      '</td><td class="num">'+fmt(r.p95)+'</td><td class="num">'+fmt(r.p99)+
      '</td><td class="num">'+fmt(r.loss)+'</td><td class="num">'+fmt(r.system_loss,0)+
      '</td><td><span class="'+(r.verdict==='PASS'?'ok':'bad')+'">'+r.verdict+'</span></td>';
    body.appendChild(tr);
  });
  tb.appendChild(body);
  $('recTable').innerHTML=''; $('recTable').appendChild(tb);
}
async function buildReport(){
  const dirs=[...document.querySelectorAll('#repPicks input:checked')].map(x=>x.value);
  if(!dirs.length){ alert(T[LANG].pickDirs); return; }
  $('genRep').disabled=true; $('genRep').textContent=T[LANG].running;
  try{
    const res=await api('/api/report',{method:'POST',headers:{'Content-Type':'application/json'},
      body:JSON.stringify({dirs})});
    $('reportPane').style.display='block';
    $('reportPane').innerHTML=((res.warnings||[]).length
      ? '<div class="warn">'+res.warnings.map(w=>T[LANG][w]||w).join('<br>')+'</div>' : '')
      +res.html;
    const a=$('dlMd'); a.style.display='inline';
    a.href=URL.createObjectURL(new Blob([res.markdown],{type:'text/markdown'}));
  }catch(e){ $('reportPane').style.display='block';
    $('reportPane').innerHTML='<div class="err">'+e.message+'</div>'; }
  $('genRep').disabled=false; $('genRep').textContent=T[LANG].gen;
}
async function boot(){
  STATE=await api('/api/state');
  $('ver').textContent='v'+STATE.version; $('runsdir').textContent=STATE.runs_dir;
  applyLang(); fillSelects(); fillCampaigns();
  dirCheckboxes($('dirPicks'),'d-'); dirCheckboxes($('repPicks'),'r-');
  $('go').onclick=startRun; $('inspectDs').onclick=inspectDataset; $('loadRecs').onclick=refreshRecords;
  $('dataset_path').onchange=()=>{
    $('dataset_format').value='auto';
    $('dataset_delimiter').value='';
    $('dataset_columns').value='';
    $('dataset_rate').value='';
    $('datasetHint').textContent=T[LANG].dsHint;
    $('datasetPreview').style.display='none';
  };
  $('genRep').onclick=buildReport; $('filter').oninput=refreshRecords;
  $('lang').onclick=()=>{LANG=LANG==='zh'?'en':'zh';applyLang();fillSelects();fillCampaigns();
    dirCheckboxes($('dirPicks'),'d-');dirCheckboxes($('repPicks'),'r-');};
  document.querySelectorAll('nav button').forEach(b=>b.onclick=()=>{
    document.querySelectorAll('nav button').forEach(x=>x.classList.remove('on'));
    document.querySelectorAll('section').forEach(x=>x.classList.remove('on'));
    b.classList.add('on'); $('tab-'+b.dataset.tab).classList.add('on');
    if(b.dataset.tab==='rec') refreshRecords();
  });
}
boot();
</script></body></html>
"""
