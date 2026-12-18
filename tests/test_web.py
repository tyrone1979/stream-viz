"""The web UI: the page loads, the API answers, one loopback run goes through it."""

from __future__ import annotations

import json
import time
import urllib.request

import pytest

from streamviz_probe import web


@pytest.fixture()
def server(tmp_path):
    runs = tmp_path / "runs"
    (runs / "contract").mkdir(parents=True)
    httpd = web.serve(port=0, runs_dir=str(runs),
                      campaigns_dir=str(tmp_path / "campaigns"),
                      report_dir=str(tmp_path / "report"), quiet=True)
    import threading
    t = threading.Thread(target=httpd.serve_forever, daemon=True)
    t.start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}"
    httpd.shutdown()


def _get(url):
    with urllib.request.urlopen(url, timeout=10) as r:
        return r.status, r.read().decode("utf-8")


def _post(url, payload):
    req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read().decode("utf-8"))


def test_page_serves(server):
    status, body = _get(server + "/")
    assert status == 200
    assert "streamviz-probe" in body
    assert "/api/run" in body
    assert 'id="host"' in body
    assert 'id="port"' in body


def test_state_lists_adapters_and_campaigns(server):
    status, body = _get(server + "/api/state")
    assert status == 200
    state = json.loads(body)
    names = {a["name"] for a in state["adapters"]}
    assert {"loopback", "kafka", "nats", "redis", "etcd"} <= names
    assert any(p["value"] == "drop_oldest" for p in state["policies"])
    assert state["default_host"] == ""
    assert state["hosts"] == []


def test_state_exposes_campaign_host(tmp_path):
    campaigns = tmp_path / "campaigns"
    campaigns.mkdir()
    (campaigns / "contract.json").write_text(json.dumps({
        "name": "contract",
        "suts": [{"name": "kafka", "label": "kafka", "address": "172.17.19.239:19092"}],
        "matrix": {"policies": ["drop_oldest"], "capacities": [8], "rates": [200],
                   "repeats": 1, "duration_s": 1},
    }), encoding="utf-8")
    httpd = web.serve(port=0, runs_dir=str(tmp_path / "runs"),
                      campaigns_dir=str(campaigns),
                      report_dir=str(tmp_path / "report"), quiet=True)
    import threading
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    try:
        _, body = _get(f"http://127.0.0.1:{httpd.server_address[1]}/api/state")
        state = json.loads(body)
        assert state["default_host"] == "172.17.19.239"
        assert state["campaigns"][0]["targets"][0]["address"] == "172.17.19.239:19092"
        assert web.replace_host("172.17.19.239:19092", "10.0.0.8") == "10.0.0.8:19092"
        assert web.replace_host("", "10.0.0.8") == ""
    finally:
        httpd.shutdown()


def test_run_through_api(server):
    job = _post(server + "/api/run", {"sut": "loopback", "rate": 200, "duration_s": 1,
                                      "capacity": 8, "policy": "drop_oldest",
                                      "enforce_sla": False})
    assert job["status"] == "running"
    deadline = time.time() + 40
    while time.time() < deadline:
        _, body = _get(server + f"/api/job?id={job['id']}")
        view = json.loads(body)
        if view["status"] != "running":
            break
        time.sleep(0.3)
    assert view["status"] == "done", view.get("error")
    rec = view["record"]
    assert rec["verdict"] == "PASS"
    assert rec["metrics"]["produced"] > 0
    assert rec["_file"].endswith(".json")


def test_records_and_report(server, tmp_path):
    job = _post(server + "/api/run", {"sut": "loopback", "rate": 200, "duration_s": 1,
                                      "capacity": 8, "policy": "drop_oldest",
                                      "enforce_sla": False})
    deadline = time.time() + 40
    while time.time() < deadline:
        _, body = _get(server + f"/api/job?id={job['id']}")
        if json.loads(body)["status"] != "running":
            break
        time.sleep(0.3)
    _, body = _get(server + "/api/records")
    rows = json.loads(body)
    assert any(d["dir"] == "ui" for d in rows["dirs"])
    out = _post(server + "/api/report", {"dirs": ["ui"]})
    assert "markdown" in out and out["html"].startswith("<")
    assert "StreamViz probe report" in out["markdown"]


def test_report_warns_when_figures_are_missing(tmp_path, monkeypatch):
    rep = tmp_path / "report"
    rep.mkdir()
    monkeypatch.setattr(web, "build_report", lambda dirs, out, title=None: _fake_report(rep))
    httpd = web.serve(port=0, runs_dir=str(tmp_path / "runs"),
                      campaigns_dir=str(tmp_path), report_dir=str(rep), quiet=True)
    import threading
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{httpd.server_address[1]}"
    try:
        (tmp_path / "runs" / "one").mkdir(parents=True)
        out = _post(base + "/api/report", {"dirs": [str(tmp_path / "runs" / "one")]})
        assert out["warnings"] == ["no_figures"]
        (rep / "figures").mkdir()
        (rep / "figures" / "f.png").write_bytes(b"\x89PNG\r\n\x1a\n")
        out = _post(base + "/api/report", {"dirs": [str(tmp_path / "runs" / "one")]})
        assert out["warnings"] == []
    finally:
        httpd.shutdown()


def _fake_report(rep):
    path = rep / "report.md"
    path.write_text("# StreamViz probe report\n\ntables only\n", encoding="utf-8")
    return str(path)


def test_figures_are_served(server, tmp_path):
    import os
    rep = web.Handler.report_dir
    os.makedirs(os.path.join(rep, "figures"), exist_ok=True)
    with open(os.path.join(rep, "figures", "fig.png"), "wb") as f:
        f.write(b"\x89PNG\r\n\x1a\n")
    with urllib.request.urlopen(server + "/files/figures/fig.png", timeout=10) as r:
        assert r.status == 200
        assert r.read(4) == b"\x89PNG"


def test_markdown_renderer_handles_report_shapes():
    md = ("# Title\n\n## Section\n\n| a | b |\n| --- | --- |\n| 1 | `x_y` |\n\n"
          "- one\n- two\n\n**bold** text\n\n![cap](figures/f.png)\n")
    out = web.md_to_html(md)
    assert "<h1>Title</h1>" in out
    assert "<table>" in out and "<code>x_y</code>" in out
    assert "<ul><li>one</li><li>two</li></ul>" in out
    assert '<img src="/files/figures/f.png"' in out
