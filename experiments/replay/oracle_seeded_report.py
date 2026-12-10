"""Write the seeded-oracle counts the manuscript cites.

The 77 constructed assertions are not included. Mutant failures are comparisons
against the reference oracle, not against the production buffer.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from tests.measurement_oracle.oracle import predict  # noqa: E402
from tests.measurement_oracle.test_seeded import (  # noqa: E402
    MUTANTS,
    N_SEQUENCES,
    POLICIES,
    SEED,
    WORKED,
    _fields,
    compare_batch,
    mutant_failures,
    sequences,
)
from tests.measurement_oracle.oracle_alt import predict_alt  # noqa: E402

OUT = _ROOT / "measurements" / "ist" / "E4_seeded" / "report.json"


def _worked() -> list[dict]:
    rows = []
    growth = {"unbounded": 2}
    for policy, capacity, items, now in WORKED:
        g = growth.get(policy, 50)
        expected = predict(policy, capacity, items, now=now, growth=g)
        rows.append({
            "policy": policy,
            "capacity": capacity,
            "growth": g,
            "items": items,
            "now": now,
            "kept": list(expected.occupancy),
            "discarded": list(expected.dropped),
            "hard_cap": list(expected.dropped_hard_cap),
            "timeout": list(expected.dropped_block),
            "discard_age": [list(pair) for pair in expected.discard_age],
            "max_occupancy": expected.max_occupancy,
        })
    return rows


def main() -> int:
    rows = sequences()
    report = compare_batch(rows)
    failed = mutant_failures(rows)
    agree = 0
    for capacity, items, now in rows:
        for policy in POLICIES:
            first = _fields(predict(policy, capacity, items, now=now))
            second = _fields(predict_alt(policy, capacity, items, now=now))
            agree += int(first == second)
    payload = {
        "seed": SEED,
        "sequences": N_SEQUENCES,
        "policies": list(POLICIES),
        "fields": [
            "kept_ids",
            "discarded_count",
            "hard_cap_count",
            "timeout_count",
            "discard_age_count_and_max",
            "max_occupancy",
        ],
        "comparisons": report["comparisons"],
        "mismatches": report["mismatches"],
        "mutant_failed_comparisons": failed,
        "mutant_names": list(MUTANTS),
        "second_implementation_agreements": agree,
        "second_implementation_pairs": N_SEQUENCES * len(POLICIES),
        "worked_examples": _worked(),
        "block_positive_wait": (
            "A capacity-1 block queue holds sequence 1. The test drains it "
            "while a producer waits with a 5 s budget. Sequence 2 is kept and "
            "the timeout counter stays 0."
        ),
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print(json.dumps({k: payload[k] for k in (
        "comparisons", "mismatches", "mutant_failed_comparisons",
        "second_implementation_agreements",
    )}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
