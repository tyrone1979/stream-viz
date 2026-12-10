"""A second writing of the admission rules.

This file does not import ``oracle.py`` or ``src.buffers``. The seeded
comparison checks that the two writings agree.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class AltExpectation:
    occupancy: list[int] = field(default_factory=list)
    dropped: list[int] = field(default_factory=list)
    dropped_hard_cap: list[int] = field(default_factory=list)
    dropped_block: list[int] = field(default_factory=list)
    discard_age: list[tuple[int, int]] = field(default_factory=list)
    max_occupancy: int = 0


def _age(now: int, ts: int) -> int:
    return now - ts


def predict_alt(
    policy: str,
    capacity: int,
    items: list[tuple[int, int]],
    *,
    now: int,
    growth: int = 50,
) -> AltExpectation:
    """Replay arrivals with one function per policy.

    ``block`` is the timeout path: a full queue drops the arrival.
    """
    if capacity < 1:
        raise ValueError("capacity must be >= 1")
    held: list[tuple[int, int]] = []
    result = AltExpectation()
    peak = 0
    hard_limit = capacity * max(1, growth)

    def note(seq: int, ts: int, hard: bool = False, timed_out: bool = False) -> None:
        result.dropped.append(seq)
        result.discard_age.append((seq, _age(now, ts)))
        if hard:
            result.dropped_hard_cap.append(seq)
        if timed_out:
            result.dropped_block.append(seq)

    for seq, ts in items:
        if policy == "drop_newest":
            if len(held) >= capacity:
                note(seq, ts)
            else:
                held.append((seq, ts))
        elif policy == "block":
            if len(held) >= capacity:
                note(seq, ts, timed_out=True)
            else:
                held.append((seq, ts))
        elif policy == "drop_oldest":
            held.append((seq, ts))
            while len(held) > capacity:
                old_seq, old_ts = held.pop(0)
                note(old_seq, old_ts)
        elif policy == "unbounded":
            held.append((seq, ts))
            while len(held) > hard_limit:
                old_seq, old_ts = held.pop(0)
                note(old_seq, old_ts, hard=True)
        else:
            raise ValueError(f"unknown policy {policy}")
        if len(held) > peak:
            peak = len(held)
    result.occupancy = [seq for seq, _ts in held]
    result.max_occupancy = peak
    return result
