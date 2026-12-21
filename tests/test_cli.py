import json
import os

from streamviz_probe.cli import main
from streamviz_probe.runner import load_records


def test_selfcheck_runs_every_policy(capsys):
    assert main(["selfcheck"]) == 0
    out = capsys.readouterr().out
    assert out.count("PASS") >= 4


def test_list_shows_loopback(capsys):
    assert main(["list"]) == 0
    assert "loopback" in capsys.readouterr().out


def test_run_writes_a_record(tmp_path):
    out = tmp_path / "rec.json"
    rc = main(["run", "--sut", "loopback", "--rate", "200", "--duration", "1",
               "--json-out", str(out)])
    assert rc == 0
    rec = json.loads(out.read_text(encoding="utf-8"))
    assert rec["verdict"] == "PASS"
    assert rec["metrics"]["produced"] > 0


def test_rescore_fails_a_frozen_record_only_with_write(tmp_path, capsys):
    runs = tmp_path / "runs"
    runs.mkdir()
    path = runs / "rec.json"
    assert main(["run", "--sut", "loopback", "--rate", "200", "--duration", "3",
                 "--json-out", str(path)]) == 0
    rec = json.loads(path.read_text(encoding="utf-8"))
    t0 = rec["load"]["t0"]
    keep = [i for i, t in enumerate(rec["sink"]["fold_end_s"]) if not t0 + 0.5 <= t < t0 + 2.0]
    for key in ("fold_end_s", "staleness_ms"):
        rec["sink"][key] = [rec["sink"][key][i] for i in keep]
    path.write_text(json.dumps(rec), encoding="utf-8")

    assert main(["rescore", "--runs", str(runs)]) == 0
    assert "PASS -> FAIL" in capsys.readouterr().out
    assert json.loads(path.read_text(encoding="utf-8"))["verdict"] == "PASS"
    assert main(["rescore", "--runs", str(runs), "--write"]) == 0
    assert json.loads(path.read_text(encoding="utf-8"))["verdict"] == "FAIL"


def test_campaign_then_report(tmp_path):
    campaign = {
        "suts": [{"name": "loopback", "address": ""}],
        "matrix": {"policies": ["drop_oldest", "drop_newest"], "capacities": [8],
                   "rates": [200.0], "repeats": 1, "duration_s": 1.0},
        "sla": {"p95_staleness_ms": 50.0},
    }
    cfg = tmp_path / "campaign.json"
    cfg.write_text(json.dumps(campaign))
    runs = tmp_path / "runs"
    assert main(["campaign", "--config", str(cfg), "--out", str(runs)]) == 0
    assert len(load_records(str(runs))) == 2
    assert main(["report", "--runs", str(runs), "--out", str(tmp_path / "rep")]) == 0
    report = (tmp_path / "rep" / "report.md").read_text(encoding="utf-8")
    assert "loopback" in report
    assert os.path.exists(tmp_path / "rep" / "report.md")


def test_report_accepts_several_directories(tmp_path):
    campaign = {
        "runs": [{"sut": "loopback", "load": {"duration_s": 1.0, "rate": 200.0},
                  "sink": {"capacity": 8, "policy": "drop_oldest"}}],
    }
    cfg = tmp_path / "c.json"
    cfg.write_text(json.dumps(campaign))
    a, b = tmp_path / "a", tmp_path / "b"
    assert main(["campaign", "--config", str(cfg), "--out", str(a)]) == 0
    assert main(["campaign", "--config", str(cfg), "--out", str(b)]) == 0
    assert main(["report", "--runs", str(a), str(b), "--out", str(tmp_path / "rep")]) == 0
    assert "2 campaign directories" in (tmp_path / "rep" / "report.md").read_text(encoding="utf-8")
