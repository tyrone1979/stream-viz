import time

from streamviz_probe import checks
from streamviz_probe.mutants import StaleViewSink
from streamviz_probe.runner import run
from streamviz_probe.spec import LoadSpec, RunSpec, SinkSpec


def _spec(**kw):
    base = dict(sut="loopback", load=LoadSpec(duration_s=1.5, rate=300.0, burst_factor=1.0),
                sink=SinkSpec(capacity=8, policy="drop_oldest", tick_s=0.02))
    base.update(kw)
    return RunSpec(**base)


def test_percentile_is_interpolated():
    assert checks.percentile([], 95) == 0.0
    assert checks.percentile([1.0], 95) == 1.0
    assert checks.percentile([0.0, 10.0], 50) == 5.0
    assert abs(checks.percentile(list(range(101)), 95) - 95.0) < 1e-9


def test_accounting_identity_holds_on_a_clean_run():
    rec = run(_spec())
    acc = checks.accounting(rec)
    assert acc["system_loss"] == 0
    assert acc["delivered"] + acc["sink_loss"] + acc["malformed"] == acc["produced"]


def test_all_checks_pass_on_a_healthy_run():
    rec = run(_spec())
    assert rec["verdict"] == "PASS", [c for c in rec["checks"] if not c["passed"]]
    names = {c["name"] for c in rec["checks"]}
    assert {"conservation", "no_system_loss", "ordering", "freshness_sla",
            "latency_sla", "recovery", "view_consistency", "fold_liveness"} <= names


def test_stale_view_sink_is_caught_by_view_consistency():
    spec = _spec(mutant="stale_view")
    rec = run(spec)
    fired = [c["name"] for c in rec["checks"] if not c["passed"]]
    assert "view_consistency" in fired
    assert rec["verdict"] == "FAIL"


def test_silent_drop_is_caught_by_system_loss():
    rec = run(_spec(sut="loopback+silent_drop"))
    fired = [c["name"] for c in rec["checks"] if not c["passed"]]
    assert "no_system_loss" in fired
    assert rec["metrics"]["system_loss"] > 0


def test_reorder_is_caught_by_ordering():
    rec = run(_spec(sut="loopback+reorder"))
    fired = [c["name"] for c in rec["checks"] if not c["passed"]]
    assert "ordering" in fired


def test_duplicate_is_caught_by_ordering():
    rec = run(_spec(sut="loopback+duplicate"))
    fired = [c["name"] for c in rec["checks"] if not c["passed"]]
    assert "ordering" in fired


def test_delay_breaks_freshness_and_latency_but_not_loss():
    rec = run(_spec(sut="loopback+delay"))
    fired = {c["name"] for c in rec["checks"] if not c["passed"]}
    assert {"freshness_sla", "latency_sla"} <= fired
    assert rec["metrics"]["system_loss"] == 0


def test_advisory_sla_does_not_decide_the_verdict():
    rec = run(_spec(sut="loopback+delay", enforce_sla=False))
    assert rec["verdict"] == "PASS"


def test_recovery_is_zero_when_the_last_fold_was_already_fresh():
    rec = run(_spec())
    rec_check = next(c for c in rec["checks"] if c["name"] == "recovery")
    assert rec_check["passed"]
