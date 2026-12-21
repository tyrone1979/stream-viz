"""Run specification objects.

A :class:`RunSpec` is the whole input of one probe execution; a :class:`LoadSpec`
describes the offered traffic.  Both serialise to plain JSON so that a campaign
file is auditable after the fact.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field, fields


@dataclass
class LoadSpec:
    """Offered traffic shape.

    ``rate`` is the mean sample rate in samples/second during a baseline window.
    A burst multiplies ``rate`` for ``burst_on_s`` out of every ``burst_period_s``.
    An outage drops every published sample for ``outage_s`` starting at
    ``outage_at_s`` (a publisher stall, not a sink stall).
    """

    duration_s: float = 8.0
    rate: float = 600.0
    channels: int = 4
    burst_factor: float = 3.0
    burst_period_s: float = 3.0
    burst_on_s: float = 0.9
    outage_at_s: float = -1.0
    outage_s: float = 0.0
    tail_s: float = 2.0
    tail_rate: float = 20.0
    payload_bytes: int = 32
    seed: int = 11
    # A real recording fills the payload.  The probe still stamps sequence,
    # channel and produce time.  ``dataset_format`` ``auto`` recognises the file.
    dataset_path: str = ""
    dataset_format: str = "auto"
    dataset_options: dict = field(default_factory=dict)

    def rate_at(self, t: float) -> float:
        """Instantaneous offered rate at elapsed time ``t`` seconds.

        After ``duration_s`` the load drops to ``tail_rate`` for ``tail_s``: a live
        source does not stop dead, and the tail is what lets a freshness check see
        the view recover.
        """
        if self.outage_s > 0 and self.outage_at_s >= 0 and self.outage_at_s <= t < self.outage_at_s + self.outage_s:
            return 0.0
        if t >= self.duration_s:
            return self.tail_rate if t < self.duration_s + self.tail_s else 0.0
        if self.burst_factor > 1.0 and self.burst_on_s > 0:
            phase = t % self.burst_period_s
            if phase < self.burst_on_s:
                return self.rate * self.burst_factor
        return self.rate


@dataclass
class SinkSpec:
    """Consumer pipeline under test: a bounded queue plus a fold loop."""

    capacity: int = 8
    policy: str = "drop_oldest"
    tick_s: float = 0.020
    block_timeout_s: float = 2.0
    growth_factor: int = 50
    # Frames folded per tick.  0 means one queue's worth, so the fold rate is
    # capacity / tick_s; a positive value fixes the fold rate while the queue
    # depth varies.
    fold_batch: int = 0

    @property
    def per_tick(self) -> int:
        return self.fold_batch if self.fold_batch > 0 else self.capacity


@dataclass
class RunSpec:
    """One probe run."""

    sut: str = "loopback"
    address: str = ""
    load: LoadSpec = field(default_factory=LoadSpec)
    sink: SinkSpec = field(default_factory=SinkSpec)
    # Declared contract, used by the pass/fail checks.
    sla_p95_staleness_ms: float = 50.0
    sla_p99_latency_ms: float = 200.0
    recovery_budget_s: float = 2.0
    # Longest interval of the load window that the view may go without an update.
    sla_max_freeze_s: float = 1.0
    enforce_sla: bool = True
    expect_no_system_loss: bool = True
    # Bookkeeping.
    label: str = ""
    repeat: int = 0
    mutant: str = ""
    options: dict = field(default_factory=dict)

    def to_json(self) -> dict:
        return asdict(self)

    @classmethod
    def from_json(cls, obj: dict) -> "RunSpec":
        load = LoadSpec(**{k: v for k, v in obj.get("load", {}).items() if k in _names(LoadSpec)})
        sink = SinkSpec(**{k: v for k, v in obj.get("sink", {}).items() if k in _names(SinkSpec)})
        head = {k: v for k, v in obj.items() if k in _names(cls) and k not in ("load", "sink")}
        return cls(load=load, sink=sink, **head)

    def slug(self) -> str:
        parts = [self.label or self.sut or "sut", self.sink.policy, f"c{self.sink.capacity}"]
        if self.sink.fold_batch > 0:
            parts.append(f"f{self.sink.fold_batch}")
        parts += [f"r{self.load.rate:g}", f"n{int(self.load.duration_s)}s"]
        if self.load.outage_s > 0:
            parts.append(f"out{self.load.outage_s:g}")
        if self.load.burst_factor > 1:
            parts.append(f"b{self.load.burst_factor:g}")
        if self.mutant:
            parts.append(self.mutant)
        parts.append(f"x{self.repeat}")
        return "_".join(parts)


def _names(cls) -> set[str]:
    return {f.name for f in fields(cls)}


def dumps(obj) -> str:
    return json.dumps(asdict(obj) if hasattr(obj, "__dataclass_fields__") else obj,
                      indent=2, sort_keys=True)
