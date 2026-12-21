"""Execution: one run, and a campaign of runs.

A run has a fixed shape -- open the path, start the sink, offer load, let the
system settle, stop the sink, close the path -- so that every number in a record
is produced by the same sequence of operations regardless of the adapter.

Records are plain JSON: a campaign is a directory of records plus an index, and a
report can be regenerated from the directory without re-running anything.
"""

from __future__ import annotations

import json
import os
import platform
import socket
import time
import traceback

from . import checks as checks_mod
from .adapters import get as get_adapter
from .loadgen import LoadGenerator
from .mutants import MUTANTS, SINK_MUTANTS, wrap
from .sink import BoundedSink
from .spec import RunSpec

MAX_LATENCY_SAMPLES = 50000


def run(spec: RunSpec, adapter_options: dict | None = None, settle_s: float = 1.5) -> dict:
    """Execute one probe run and return a JSON-ready record."""
    adapter_cls = get_adapter(spec.sut)
    if spec.mutant in MUTANTS:
        adapter_cls = wrap(adapter_cls, spec.mutant)
    options = {**dict(adapter_options or {}), **dict(spec.options or {})}
    record: dict = {
        "spec": spec.to_json(),
        "env": {
            "host": socket.gethostname(),
            "platform": platform.platform(),
            "python": platform.python_version(),
            "started_at": time.time(),
        },
        "status": "ok",
    }
    adapter = adapter_cls(spec.address, **options)
    sink_cls = SINK_MUTANTS.get(spec.mutant, BoundedSink)
    sink = sink_cls(spec.sink)
    drained = True
    quiet = True
    try:
        adapter.open()
        sink.start()
        adapter.start_consume(sink.push)
        load = LoadGenerator(adapter, spec.load)
        load_res = load.run()
        try:
            adapter.flush()  # nothing may sit in a mutant buffer while we settle
        except Exception:
            pass
        budget = max(6.0, spec.sink.block_timeout_s * 3 + settle_s)
        stall = max(1.0, spec.sink.block_timeout_s * 2 + 0.5)
        drained, quiet = _settle(sink, load_res["produced"], budget, stall)
        time.sleep(min(settle_s, 0.5))
    except Exception as exc:  # keep the campaign going
        record["status"] = "error"
        record["error"] = f"{type(exc).__name__}: {exc}"
        record["traceback"] = traceback.format_exc()
        load_res = {"produced": 0, "per_channel": [], "duration_s": 0.0,
                    "achieved_rate": 0.0, "batches": 0, "target_rate": spec.load.rate,
                    "t0": 0.0, "t_end": 0.0}
    finally:
        try:
            adapter_stats = adapter.stats()
        except Exception:
            adapter_stats = {}
        # Close the path before the sink: an adapter may still hold frames in a
        # mutant buffer or a producer queue, and those must land while the sink is
        # open or they would be misread as system loss.
        try:
            adapter.close()
        except Exception:
            pass
        sink_res = sink.stop()
        record["adapter"] = {"name": adapter.name, "options": options,
                             "stats": _jsonable(adapter_stats)}
        record["load"] = load_res
        record["sink"] = {
            "counters": sink_res.counters,
            "staleness_ms": [round(v, 3) for v in sink_res.staleness_ms],
            "fold_end_s": [round(v, 6) for v in sink_res.fold_end_s],
            "tick_end_s": [round(v, 6) for v in sink_res.tick_end_s],
            "discard_age_ms": [round(v, 3) for v in _thin(sink_res.discard_age_ms, MAX_LATENCY_SAMPLES)],
            "latency_ms": [round(v, 3) for v in _thin(sink_res.latency_ms, MAX_LATENCY_SAMPLES)],
            "accepted_max_seq": {str(k): v for k, v in sink_res.accepted_max_seq.items()},
            "folded_max_seq": {str(k): v for k, v in sink_res.folded_max_seq.items()},
            "view_seq": {str(k): v for k, v in sink_res.view_seq.items()},
            "tick_measured_s": round(sink_res.tick_measured_s, 6),
        }

    record["metrics"] = _metrics(record)
    record["settle"] = {"drained": bool(drained), "quiet": bool(quiet),
                        "unretrieved": max(0, record["load"]["produced"] - sink_res.counters["offered"])}
    check_list = checks_mod.evaluate(record, enforce_sla=spec.enforce_sla,
                                     expect_no_system_loss=spec.expect_no_system_loss)
    record["checks"] = [c.as_dict() for c in check_list]
    record["verdict"] = checks_mod.verdict(check_list)
    record["env"]["finished_at"] = time.time()
    record["slug"] = spec.slug()
    return record


def _settle(sink: BoundedSink, produced: int, timeout: float, stall_s: float):
    """Wait until every produced frame has reached the sink, then let it fold.

    A frame still inside the transport when the run ends is not a loss, it is a
    frame whose delivery has not been observed yet.  Waiting for it keeps the
    loss accounting honest for policies that stall the consumer.

    Returns ``(drained, quiet)``.  ``drained`` means every frame showed up.
    ``quiet`` means the transport went silent with frames outstanding: nothing
    more is coming, so the remainder really was swallowed rather than still in
    flight.  A run that is neither drained nor quiet hit the budget with traffic
    moving and cannot say what happened to the tail.
    """
    deadline = time.time() + timeout
    last_seen = sink.c.offered
    last_change = time.time()
    while time.time() < deadline:
        offered = sink.c.offered
        if offered >= produced:
            return True, True
        if offered != last_seen:
            last_seen = offered
            last_change = time.time()
        elif time.time() - last_change > stall_s:
            return False, True
        time.sleep(0.02)
    return sink.c.offered >= produced, False


def _thin(values: list[float], limit: int) -> list[float]:
    """At most ``limit`` values taken evenly across the whole run, in order.

    Keeping the first ``limit`` would describe only the start of a fast run.
    """
    if len(values) <= limit:
        return list(values)
    step = len(values) / limit
    return [values[int(i * step)] for i in range(limit)]


def _jsonable(obj):
    """Make adapter counters safe to serialise.

    Client libraries return whatever their protocol uses -- Redis hands back a
    stream id as bytes -- and one unserialisable counter must not abort a campaign
    halfway through.
    """
    if isinstance(obj, dict):
        return {str(k): _jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set)):
        return [_jsonable(v) for v in obj]
    if isinstance(obj, (bytes, bytearray)):
        return obj.decode("utf-8", "replace")
    if obj is None or isinstance(obj, (str, int, float, bool)):
        return obj
    return str(obj)


def _metrics(record: dict) -> dict:
    sink = record["sink"]
    load = record["load"]
    spec = record["spec"]
    acc = checks_mod.accounting(record)
    per_tick = spec["sink"].get("fold_batch") or spec["sink"]["capacity"]
    tick = spec["sink"]["tick_s"]
    service_rate = per_tick / tick if tick else 0.0
    stale = sink["staleness_ms"]
    out = {
        "produced": acc["produced"],
        "delivered": acc["delivered"],
        "admitted": acc["admitted"],
        "sink_loss": acc["sink_loss"],
        "system_loss": acc["system_loss"],
        "loss_rate": round(acc["loss_rate"], 6),
        "system_loss_rate": round(acc["system_loss_rate"], 6),
        "achieved_rate": round(load["achieved_rate"], 2),
        "service_rate": round(service_rate, 1),
        "rho": round(load["achieved_rate"] / service_rate, 4) if service_rate else 0.0,
        "p50_staleness_ms": round(checks_mod.percentile(stale, 50), 2),
        "p95_staleness_ms": round(checks_mod.percentile(stale, 95), 2),
        "p99_staleness_ms": round(checks_mod.percentile(stale, 99), 2),
        "max_staleness_ms": round(max(stale), 2) if stale else 0.0,
        "p50_latency_ms": round(checks_mod.percentile(sink["latency_ms"], 50), 2),
        "p99_latency_ms": round(checks_mod.percentile(sink["latency_ms"], 99), 2),
        "discard_age_p50_ms": round(checks_mod.percentile(sink["discard_age_ms"], 50), 2),
        "folds": sink["counters"]["folds"],
        "nonempty_folds": sink["counters"]["nonempty_folds"],
        "max_occupancy": sink["counters"]["max_occupancy"],
        "tick_measured_ms": round(sink["tick_measured_s"] * 1000.0, 2),
    }
    return out


def run_campaign(specs: list[RunSpec], out_dir: str, adapter_options: dict | None = None,
                 settle_s: float = 1.5, quiet: bool = False) -> str:
    """Run every spec, write one record per run plus ``index.json``."""
    os.makedirs(out_dir, exist_ok=True)
    index = []
    for i, spec in enumerate(specs, 1):
        try:
            rec = run(spec, adapter_options=adapter_options, settle_s=settle_s)
        except Exception as exc:  # one bad run must not end a 120-run campaign
            rec = {"spec": spec.to_json(), "status": "error",
                   "error": f"{type(exc).__name__}: {exc}", "slug": spec.slug()}
        name = f"{i:03d}_{rec['slug']}.json"
        with open(os.path.join(out_dir, name), "w", encoding="utf-8") as f:
            json.dump(rec, f, indent=1, default=str)
        m = rec.get("metrics", {})
        index.append({"file": name, "sut": spec.sut, "policy": spec.sink.policy,
                      "capacity": spec.sink.capacity, "rate": spec.load.rate,
                      "repeat": spec.repeat, "mutant": spec.mutant,
                      "status": rec["status"], "verdict": rec.get("verdict"),
                      "p95_staleness_ms": m.get("p95_staleness_ms"),
                      "loss_rate": m.get("loss_rate"),
                      "system_loss": m.get("system_loss")})
        if not quiet:
            print(f"[{i}/{len(specs)}] {rec['slug']:<58} {rec.get('verdict','?')} "
                  f"p95={m.get('p95_staleness_ms')}ms loss={m.get('loss_rate')}")
    with open(os.path.join(out_dir, "index.json"), "w", encoding="utf-8") as f:
        json.dump(index, f, indent=2)
    return os.path.join(out_dir, "index.json")


def load_records(run_dir: str) -> list[dict]:
    records = []
    for name in sorted(os.listdir(run_dir)):
        if not name.endswith(".json") or name == "index.json":
            continue
        with open(os.path.join(run_dir, name), "r", encoding="utf-8") as f:
            records.append(json.load(f))
    return records
