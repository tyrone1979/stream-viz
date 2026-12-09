"""Independent FIFO oracle.

This module does not import ``src.buffers``. Expected accept/drop sequences
are computed here, then tests compare them with ``BoundedFIFO``.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class Expectation:
    occupancy: list[int] = field(default_factory=list)
    dropped: list[int] = field(default_factory=list)
    dropped_hard_cap: list[int] = field(default_factory=list)
    dropped_block: list[int] = field(default_factory=list)
    discard_age: list[tuple[int, int]] = field(default_factory=list)
    max_occupancy: int = 0


def predict(
    policy: str,
    capacity: int,
    items: list[tuple[int, int]],
    *,
    now: int,
    growth: int = 50,
) -> Expectation:
    """Replay ``items`` as (seq, source_timestamp) at a fixed clock ``now``.

    ``block`` is the timeout path: a full buffer drops the arrival. The test
    sets the production ``block_budget`` to 0 so that path is taken at once.
    """
    if capacity < 1:
        raise ValueError("capacity must be >= 1")
    limit = capacity * max(1, growth) if policy == "unbounded" else capacity
    queue: list[tuple[int, int]] = []
    out = Expectation()
    peak = 0
    for seq, ts in items:
        if policy == "drop_newest" and len(queue) >= capacity:
            out.dropped.append(seq)
            out.discard_age.append((seq, now - ts))
        elif policy == "block" and len(queue) >= capacity:
            out.dropped.append(seq)
            out.dropped_block.append(seq)
            out.discard_age.append((seq, now - ts))
        else:
            queue.append((seq, ts))
            while len(queue) > limit:
                victim_seq, victim_ts = queue.pop(0)
                out.dropped.append(victim_seq)
                if policy == "unbounded":
                    out.dropped_hard_cap.append(victim_seq)
                out.discard_age.append((victim_seq, now - victim_ts))
        peak = max(peak, len(queue))
    out.occupancy = [seq for seq, _ts in queue]
    out.max_occupancy = peak
    return out
