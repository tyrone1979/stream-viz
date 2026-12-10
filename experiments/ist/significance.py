"""Execution-level sign tests and the within-cell permutation limit.

Packets and folds are not samples. The repeated unit is the execution.
A cell with three executions against three cannot reach a two-sided
permutation p below 0.10, because C(6, 3) = 20.
"""

from __future__ import annotations

import itertools
import json
import math
import random
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

POLICIES = ("drop_oldest", "drop_newest", "block", "unbounded")
E2_RAW = _ROOT / "measurements" / "ist" / "E2_burst_robustness" / "raw"
DOMAIN_RAW = _ROOT / "measurements" / "ist" / "E5_domains" / "short" / "raw"
OUT = _ROOT / "measurements" / "ist" / "E5_domains" / "significance.json"


def _median(values: list[float]) -> float:
    ordered = sorted(values)
    mid = len(ordered) // 2
    if len(ordered) % 2:
        return float(ordered[mid])
    return (ordered[mid - 1] + ordered[mid]) / 2.0


def _sign_p(negatives: int, positives: int) -> float:
    """Two-sided exact sign test. Ties are excluded."""
    n = negatives + positives
    if n == 0:
        return 1.0
    tail = min(negatives, positives)
    total = sum(math.comb(n, i) for i in range(tail + 1))
    if 2 * tail == n:
        return min(1.0, total / 2**n)
    return min(1.0, 2 * total / 2**n)


def _load(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def e2_seed_test() -> dict:
    grouped: dict[tuple[str, str], list[float]] = {}
    for path in E2_RAW.glob("seed*.json"):
        row = _load(path)
        if not row.get("valid", True):
            continue
        # seed131_drop_oldest_rep3
        stem = path.stem
        seed, rest = stem.split("_", 1)
        policy, _rep = rest.rsplit("_", 1)
        value = row.get("latency", {}).get("staleness_p95_ms")
        if value is None:
            continue
        grouped.setdefault((seed, policy), []).append(float(value))
    seeds = sorted({seed for seed, _policy in grouped})
    medians = {
        seed: {
            policy: _median(grouped[(seed, policy)])
            for policy in POLICIES
            if (seed, policy) in grouped
        }
        for seed in seeds
    }
    pairs = {}
    for i, left in enumerate(POLICIES):
        for right in POLICIES[i + 1 :]:
            neg = pos = ties = 0
            for seed in seeds:
                a = medians[seed].get(left)
                b = medians[seed].get(right)
                if a is None or b is None:
                    continue
                if a < b:
                    neg += 1
                elif a > b:
                    pos += 1
                else:
                    ties += 1
            pairs[f"{left}_vs_{right}"] = {
                "left_lower": neg,
                "right_lower": pos,
                "ties": ties,
                "two_sided_p": _sign_p(neg, pos),
            }
    return {"seeds": len(seeds), "medians": medians, "pairs": pairs}


def _cell_permutation(left: list[float], right: list[float]) -> dict:
    """Exact two-sided permutation of the mean difference. n is small."""
    observed = _median(left) - _median(right)
    pool = left + right
    n_left = len(left)
    extreme = 0
    total = 0
    # All subsets of size n_left.
    for choice in itertools.combinations(range(len(pool)), n_left):
        chosen = [pool[i] for i in choice]
        rest = [pool[i] for i in range(len(pool)) if i not in choice]
        stat = _median(chosen) - _median(rest)
        total += 1
        if abs(stat) >= abs(observed) - 1e-12:
            extreme += 1
    return {
        "n_left": n_left,
        "n_right": len(right),
        "observed_median_difference": observed,
        "assignments": total,
        "two_sided_p": extreme / total if total else 1.0,
    }


def domain_tests() -> dict:
    grouped: dict[tuple[str, str], list[float]] = {}
    for path in DOMAIN_RAW.glob("*_r2.00_c8_*.json"):
        row = _load(path)
        if not row.get("valid"):
            continue
        # mitdb_r2.00_c8_drop_oldest_rep1
        dataset, _ratio, _cap, policy, _rep = _split(path.stem)
        value = float(row["latency"]["staleness_p95_ms"])
        grouped.setdefault((dataset, policy), []).append(value)
    datasets = sorted({dataset for dataset, _policy in grouped})
    recording = {}
    for dataset in datasets:
        recording[dataset] = {
            policy: _median(grouped[(dataset, policy)])
            for policy in POLICIES
            if (dataset, policy) in grouped and len(grouped[(dataset, policy)]) == 3
        }
    pairs = {}
    per_cell = {}
    for i, left in enumerate(POLICIES):
        for right in POLICIES[i + 1 :]:
            neg = pos = ties = 0
            usable = []
            for dataset in datasets:
                a = recording[dataset].get(left)
                b = recording[dataset].get(right)
                if a is None or b is None:
                    continue
                usable.append(dataset)
                if a < b:
                    neg += 1
                elif a > b:
                    pos += 1
                else:
                    ties += 1
                per_cell[f"{dataset}:{left}_vs_{right}"] = _cell_permutation(
                    grouped[(dataset, left)], grouped[(dataset, right)]
                )
            pairs[f"{left}_vs_{right}"] = {
                "recordings": len(usable),
                "left_lower": neg,
                "right_lower": pos,
                "ties": ties,
                "two_sided_p": _sign_p(neg, pos),
                "stratified_permutation": _stratified(grouped, left, right),
            }
    return {
        "ratio": 2.0,
        "capacity": 8,
        "recordings": recording,
        "sign_test": pairs,
        "per_cell_permutation": per_cell,
        "per_cell_limit": {
            "executions_per_policy": 3,
            "assignments": math.comb(6, 3),
            "minimum_two_sided_p": 2 / math.comb(6, 3),
        },
    }


def _stratified(grouped, left: str, right: str, draws: int = 20000, seed: int = 20261209) -> dict:
    """Shuffle policy labels inside each recording. The statistic is the sum of median differences."""
    pools = []
    observed = 0.0
    datasets = sorted({dataset for dataset, policy in grouped if policy in (left, right)})
    for dataset in datasets:
        a = grouped.get((dataset, left))
        b = grouped.get((dataset, right))
        if not a or not b or len(a) != 3 or len(b) != 3:
            continue
        observed += _median(a) - _median(b)
        pools.append(list(a) + list(b))
    rng = random.Random(seed)
    extreme = 0
    for _ in range(draws):
        stat = 0.0
        for pool in pools:
            order = pool[:]
            rng.shuffle(order)
            stat += _median(order[:3]) - _median(order[3:])
        if abs(stat) + 1e-9 >= abs(observed):
            extreme += 1
    return {
        "draws": draws,
        "seed": seed,
        "recordings": len(pools),
        "observed_sum_of_median_differences": observed,
        "monte_carlo_two_sided_p": (extreme / draws) if draws else 1.0,
    }


def _split(stem: str) -> tuple[str, str, str, str, str]:
    for policy in POLICIES:
        token = f"_{policy}_rep"
        if token in stem:
            left, rep = stem.split(token)
            dataset, ratio, cap = left.split("_")
            return dataset, ratio, cap, policy, "rep" + rep
    raise ValueError(f"unrecognised raw name {stem}")


def main() -> int:
    payload = {
        "unit": "execution",
        "e2": e2_seed_test() if E2_RAW.is_dir() else None,
        "cross_domain": domain_tests() if DOMAIN_RAW.is_dir() else None,
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    e2_pairs = (payload.get("e2") or {}).get("pairs") or {}
    domain_pairs = ((payload.get("cross_domain") or {}).get("sign_test") or {})
    print("E2 pairs", json.dumps(e2_pairs, indent=2))
    print("domain pairs", json.dumps(domain_pairs, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
