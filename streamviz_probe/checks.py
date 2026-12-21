"""Checks: the part of the probe that decides pass or fail.

Every check is computed from the run record alone, uses only quantities the probe
measured (or counters the system itself published), and is defined for any
adapter.  A check has a value, a limit and a verdict; ``advisory`` checks are
reported but do not decide the run, which lets the same instrument be used both
as a contract test (tight limits, safe load) and as a characterisation run
(limits off, overload).

The set is deliberately small.  Each check answers a question a reviewer of a
streaming pipeline would ask:

``conservation``        does the accounting close?  (probe self-consistency)
``no_system_loss``      did the system drop frames the publisher handed over?
``ordering``            did the delivered stream keep per-channel order, no duplicates?
``freshness_sla``       is the folded view within the declared age budget?
``latency_sla``         is the delivery path within the declared latency budget?
``recovery``            after the load stops, does the view come back under budget?
``view_freeze``         during the load, does the view ever go too long without an update?
``view_consistency``    does the folded view hold exactly the newest accepted sample?
``fold_liveness``       is the fold loop actually ticking?
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class Check:
    name: str
    passed: bool
    value: Any
    limit: Any
    detail: str = ""
    advisory: bool = False

    def as_dict(self) -> dict:
        return {"name": self.name, "passed": self.passed, "value": self.value,
                "limit": self.limit, "detail": self.detail, "advisory": self.advisory}


def percentile(values: list[float], q: float) -> float:
    """Linear-interpolated percentile; ``q`` in [0, 100].  Empty -> 0.0."""
    if not values:
        return 0.0
    data = sorted(values)
    if len(data) == 1:
        return float(data[0])
    pos = (len(data) - 1) * (q / 100.0)
    lo = int(pos)
    hi = min(lo + 1, len(data) - 1)
    frac = pos - lo
    return float(data[lo] * (1 - frac) + data[hi] * frac)


def _counters(record: dict) -> dict:
    return record["sink"]["counters"]


def accounting(record: dict) -> dict:
    """Split every published frame into folded, discarded and undelivered."""
    c = _counters(record)
    produced = record["load"]["produced"]
    # A second delivery of a frame is offered and folded like any other, but it is
    # not a frame the publisher produced: it must not offset a frame the system lost.
    duplicates = c.get("duplicate_deliveries", 0)
    handed = c["offered"] - c["malformed"] - duplicates
    sink_loss = (c["dropped_fifo"] + c["dropped_hardcap"] + c["dropped_block_timeout"]
                 + c["shutdown_discards"] + c["residual"])
    system_loss = produced - handed
    total_loss = sink_loss + system_loss + c["malformed"]
    return {
        "produced": produced,
        "delivered": c["folded"],
        "admitted": c["admitted"],
        "sink_loss": sink_loss,
        "system_loss": system_loss,
        "malformed": c["malformed"],
        "duplicates": duplicates,
        "residual": c["shutdown_discards"] + c["residual"],
        "loss_rate": total_loss / produced if produced else 0.0,
        "system_loss_rate": system_loss / produced if produced else 0.0,
    }


def longest_freeze(record: dict) -> float:
    """Longest interval in [t0, t_end] without a non-empty fold, edges included."""
    t0, t_end = record["load"]["t0"], record["load"]["t_end"]
    if t_end <= t0:
        return 0.0
    folds = [t for t in record["sink"]["fold_end_s"] if t0 <= t <= t_end]
    edges = [t0, *folds, t_end]
    return max(b - a for a, b in zip(edges, edges[1:]))


def rescore(record: dict) -> dict:
    """Re-apply the current checks to a stored record, leaving the measurements alone."""
    spec = record["spec"]
    check_list = evaluate(record, enforce_sla=spec.get("enforce_sla", True),
                          expect_no_system_loss=spec.get("expect_no_system_loss", True))
    record["checks"] = [c.as_dict() for c in check_list]
    record["verdict"] = verdict(check_list)
    return record


def evaluate(record: dict, enforce_sla: bool = True, expect_no_system_loss: bool = True) -> list[Check]:
    spec = record["spec"]
    sink = record["sink"]
    counters = sink["counters"]
    acc = accounting(record)
    p95_stale = percentile(sink["staleness_ms"], 95)
    p99_lat = percentile(sink["latency_ms"], 99)
    tick = spec["sink"]["tick_s"]
    checks: list[Check] = []

    accounted = acc["delivered"] + acc["sink_loss"] + acc["system_loss"] + acc["malformed"]
    expected = acc["produced"] + acc["duplicates"]
    checks.append(Check(
        "conservation",
        accounted == expected,
        accounted,
        expected,
        f"delivered {acc['delivered']} + sink_loss {acc['sink_loss']} + "
        f"system_loss {acc['system_loss']} + malformed {acc['malformed']}"
        + (f"; produced {acc['produced']} + duplicates {acc['duplicates']}" if acc["duplicates"] else ""),
    ))

    settle = record.get("settle", {})
    quiet = settle.get("quiet", True)
    lost = acc["system_loss"]
    checks.append(Check(
        "no_system_loss",
        lost <= 0,
        lost,
        0,
        "frames the publisher handed over but the system never delivered"
        + ("" if quiet else "; the tail was still in flight when the budget ran out"),
        advisory=(not expect_no_system_loss) or (not quiet),
    ))

    checks.append(Check(
        "ordering",
        counters["out_of_order"] == 0 and counters["duplicate_deliveries"] == 0,
        counters["out_of_order"] + counters["duplicate_deliveries"],
        0,
        f"out_of_order {counters['out_of_order']}, duplicates {counters['duplicate_deliveries']}",
    ))

    checks.append(Check(
        "freshness_sla",
        p95_stale <= spec["sla_p95_staleness_ms"],
        round(p95_stale, 2),
        spec["sla_p95_staleness_ms"],
        "p95 post-fold staleness (ms)",
        advisory=not enforce_sla,
    ))

    checks.append(Check(
        "latency_sla",
        p99_lat <= spec["sla_p99_latency_ms"],
        round(p99_lat, 2),
        spec["sla_p99_latency_ms"],
        "p99 delivery latency (ms)",
        advisory=not enforce_sla,
    ))

    t_end = record["load"]["t_end"]
    pairs = list(zip(sink["fold_end_s"], sink["staleness_ms"]))
    fresh_after = [(t, s) for t, s in pairs if t >= t_end and s <= spec["sla_p95_staleness_ms"]]
    if fresh_after:
        recovery = fresh_after[0][0] - t_end
    elif pairs and pairs[-1][1] <= spec["sla_p95_staleness_ms"]:
        recovery = 0.0  # the last fold was already under budget: nothing to recover
    else:
        recovery = float("inf")
    checks.append(Check(
        "recovery",
        recovery <= spec["recovery_budget_s"],
        "never" if recovery == float("inf") else round(recovery, 3),
        spec["recovery_budget_s"],
        "seconds from end of load to the first fold under budget",
        advisory=not enforce_sla,
    ))

    # Staleness is scored on the folds that happen, so a view that stops updating
    # and later resumes with fresh samples keeps a low p95.  The freeze closes that
    # gap: the window edges count, so a view that never updates freezes for the
    # whole load.
    freeze = longest_freeze(record)
    max_freeze = spec.get("sla_max_freeze_s", 1.0)
    checks.append(Check(
        "view_freeze",
        freeze <= max_freeze,
        round(freeze, 3),
        max_freeze,
        "longest interval of the load window without a view update (s)",
        advisory=not enforce_sla,
    ))

    view = {int(k): v for k, v in sink["view_seq"].items()}
    folded = {int(k): v for k, v in sink.get("folded_max_seq", {}).items()}
    mismatch = {ch: (folded.get(ch), view.get(ch)) for ch in folded if view.get(ch) != folded[ch]}
    checks.append(Check(
        "view_consistency",
        not mismatch,
        len(mismatch),
        0,
        f"channels whose folded view is not the newest folded sample: {mismatch}" if mismatch else "",
    ))

    ticks = sink.get("tick_end_s") or sink["fold_end_s"]
    gaps = [b - a for a, b in zip(ticks, ticks[1:])]
    worst_gap = max(gaps) if gaps else float("inf")
    checks.append(Check(
        "fold_liveness",
        counters["folds"] > 0 and worst_gap <= max(10 * tick, 0.5),
        round(worst_gap, 3) if gaps else "no folds",
        round(max(10 * tick, 0.5), 3),
        f"{counters['folds']} folds, largest gap between fold ticks (s)",
    ))
    return checks


def verdict(checks: list[Check]) -> str:
    deciding = [c for c in checks if not c.advisory]
    return "PASS" if all(c.passed for c in deciding) else "FAIL"
