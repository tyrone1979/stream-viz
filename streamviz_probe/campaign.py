"""Campaign description -> list of run specs.

A campaign file is JSON.  It names the systems under test, the matrix to sweep, and
the contract that the checks enforce.  Two shapes are accepted::

    {"suts": [{"name": "kafka", "address": "10.0.0.5:19092"}],
     "matrix": {"policies": ["drop_oldest"], "capacities": [8], "rates": [600],
                "repeats": 1, "duration_s": 8},
     "sla": {"p95_staleness_ms": 50}}

    {"runs": [{"sut": "kafka", "address": "...", ...}]}

The first shape is the common one; the second exists for hand-written edge cases
such as a single run with a burst and an outage.

A system entry may carry its own ``sla`` (and ``enforce_sla`` /
``expect_no_system_loss``): a micro-batch engine and a broker do not share a
latency floor, and a declared contract belongs in the campaign, not in the code.
"""

from __future__ import annotations

import itertools
import json

from .spec import LoadSpec, RunSpec, SinkSpec

DEFAULT_SLA = {"p95_staleness_ms": 50.0, "p99_latency_ms": 200.0, "recovery_budget_s": 2.0,
               "max_freeze_s": 1.0}


def load(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def build_specs(cfg: dict, overrides: dict | None = None) -> list[RunSpec]:
    overrides = overrides or {}
    sla = {**DEFAULT_SLA, **cfg.get("sla", {})}
    specs: list[RunSpec] = []

    for run in cfg.get("runs", []):
        specs.append(_spec_from_dict(run, sla, overrides))
    if specs:
        return specs

    m = {**{"policies": ["drop_oldest"], "capacities": [8], "rates": [600.0],
            "repeats": 1, "duration_s": 8.0, "channels": 4, "fold_batches": [0]},
         **cfg.get("matrix", {})}
    load_cfg = {**cfg.get("load", {})}
    for sut in cfg["suts"]:
        # A per-system contract: a micro-batch engine and a broker do not have the
        # same floor, and declaring that in the campaign keeps it out of the code.
        sut_sla = {**sla, **sut.get("sla", {})}
        for policy, cap, fold_batch, rate, rep in itertools.product(
                m["policies"], m["capacities"], m["fold_batches"], m["rates"],
                range(int(m["repeats"]))):
            load = LoadSpec(
                duration_s=float(m["duration_s"]),
                rate=float(rate),
                channels=int(m["channels"]),
                burst_factor=float(m.get("burst_factor", load_cfg.get("burst_factor", 1.0))),
                burst_period_s=float(load_cfg.get("burst_period_s", 3.0)),
                burst_on_s=float(load_cfg.get("burst_on_s", 0.9)),
                outage_at_s=float(load_cfg.get("outage_at_s", -1.0)),
                outage_s=float(load_cfg.get("outage_s", 0.0)),
                payload_bytes=int(load_cfg.get("payload_bytes", 32)),
                seed=int(load_cfg.get("seed", 11)) + rep,
                dataset_path=str(load_cfg.get("dataset_path", "")),
                dataset_format=str(load_cfg.get("dataset_format", "auto")),
                dataset_options=dict(load_cfg.get("dataset_options") or {}),
            )
            spec = RunSpec(
                sut=sut["name"],
                address=sut.get("address", ""),
                load=load,
                sink=SinkSpec(capacity=int(cap), policy=policy,
                              tick_s=float(m.get("tick_s", 0.020)),
                              fold_batch=int(fold_batch)),
                sla_p95_staleness_ms=float(sut_sla["p95_staleness_ms"]),
                sla_p99_latency_ms=sut_sla["p99_latency_ms"],
                recovery_budget_s=sut_sla["recovery_budget_s"],
                sla_max_freeze_s=float(sut_sla["max_freeze_s"]),
                enforce_sla=bool(sut.get("enforce_sla", cfg.get("enforce_sla", True))),
                expect_no_system_loss=bool(sut.get("expect_no_system_loss", True)),
                mutant=sut.get("mutant", ""),
                repeat=rep,
                label=sut.get("label", ""),
                options=dict(sut.get("options", {})),
            )
            specs.append(spec)
    return specs


def _spec_from_dict(run: dict, sla: dict, overrides: dict) -> RunSpec:
    run = {**run, **overrides}
    # LoadSpec defaults to a bursty load; a hand-written run gets one only when it asks.
    load = LoadSpec(**{"burst_factor": 1.0, **run.get("load", {})})
    sink = SinkSpec(**{k: v for k, v in run.get("sink", {}).items()})
    return RunSpec(
        sut=run["sut"],
        address=run.get("address", ""),
        load=load,
        sink=sink,
        sla_p95_staleness_ms=float(run.get("sla_p95_staleness_ms", sla["p95_staleness_ms"])),
        sla_p99_latency_ms=float(run.get("sla_p99_latency_ms", sla["p99_latency_ms"])),
        recovery_budget_s=float(run.get("recovery_budget_s", sla["recovery_budget_s"])),
        sla_max_freeze_s=float(run.get("sla_max_freeze_s", sla["max_freeze_s"])),
        enforce_sla=bool(run.get("enforce_sla", True)),
        expect_no_system_loss=bool(run.get("expect_no_system_loss", True)),
        mutant=run.get("mutant", ""),
        label=run.get("label", ""),
        options=dict(run.get("options", {})),
    )
