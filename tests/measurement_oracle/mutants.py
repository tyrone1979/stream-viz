"""Copies of the admission rules with one planted mistake each.

These functions do not import ``src.buffers``. A seeded batch compares each
copy with the oracle. The production buffer is left unchanged.
"""

from __future__ import annotations

from tests.measurement_oracle.oracle import Expectation


def predict_mutant(
    kind: str,
    policy: str,
    capacity: int,
    items: list[tuple[int, int]],
    *,
    now: int,
    growth: int = 50,
) -> Expectation:
    """Replay ``items`` with the named mistake.

    ``drop_newest_for_oldest`` evicts the tail when drop-oldest should evict
    the head. ``off_by_one`` treats a full queue as still open.
    ``wrong_growth`` uses one less than the configured growth factor.
    ``wrong_clock`` subtracts the timestamp from ``now + 1000``.
    """
    if capacity < 1:
        raise ValueError("capacity must be >= 1")
    clock = now + 1000 if kind == "wrong_clock" else now
    used_growth = growth - 1 if kind == "wrong_growth" else growth
    if used_growth < 1:
        used_growth = 1
    limit = capacity * max(1, used_growth) if policy == "unbounded" else capacity
    queue: list[tuple[int, int]] = []
    out = Expectation()
    peak = 0
    for seq, ts in items:
        if policy == "drop_newest" and len(queue) >= capacity:
            out.dropped.append(seq)
            out.discard_age.append((seq, clock - ts))
        elif policy == "block" and len(queue) >= capacity:
            out.dropped.append(seq)
            out.dropped_block.append(seq)
            out.discard_age.append((seq, clock - ts))
        else:
            queue.append((seq, ts))
            while True:
                # The planted off-by-one writes ``>=`` where the rule writes ``>``.
                over = len(queue) >= limit if kind == "off_by_one" else len(queue) > limit
                if not over:
                    break
                if kind == "drop_newest_for_oldest" and policy == "drop_oldest":
                    victim_seq, victim_ts = queue.pop()
                else:
                    victim_seq, victim_ts = queue.pop(0)
                out.dropped.append(victim_seq)
                if policy == "unbounded":
                    out.dropped_hard_cap.append(victim_seq)
                out.discard_age.append((victim_seq, clock - victim_ts))
        peak = max(peak, len(queue))
    out.occupancy = [seq for seq, _ts in queue]
    out.max_occupancy = peak
    return out
