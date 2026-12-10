"""Figures and analysis notes from the raw IST runs.

    python -m experiments.replay.analyze

Numbers in the notes are read from the raw files. A missing experiment is
reported as missing.
"""

from __future__ import annotations

import csv
import json
import sys
from collections import defaultdict
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

FIG = _ROOT / "figures" / "ist"
NOTES = _ROOT / "research" / "ist_migration"
LABEL = {
    "drop_oldest": "drop-oldest",
    "drop_newest": "drop-newest",
    "block": "block",
    "unbounded": "capped-growth (50×)",
}
ORDER = ("drop_oldest", "drop_newest", "block", "unbounded")
COLOR = {
    "drop_oldest": "#1a5276",
    "drop_newest": "#b9770e",
    "block": "#922b21",
    "unbounded": "#1e8449",
}


def _load_dir(path: Path) -> list[dict]:
    rows = []
    if not path.is_dir():
        return rows
    for file in sorted(path.glob("*.json")):
        rows.append(json.loads(file.read_text(encoding="utf-8")))
    return rows


def _median(values: list[float]) -> float:
    ordered = sorted(values)
    if not ordered:
        return 0.0
    mid = len(ordered) // 2
    if len(ordered) % 2:
        return float(ordered[mid])
    return (ordered[mid - 1] + ordered[mid]) / 2.0


def _style():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    return plt


def _e1(plt) -> list[str]:
    summary_path = _ROOT / "measurements" / "ist" / "E1_rate_capacity" / "summary.csv"
    lines = ["# E1 rate and capacity", ""]
    if not summary_path.is_file():
        lines.append("E1 summary is not on disk.")
        return lines
    with summary_path.open(encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    primary = [row for row in rows if row["dataset"] == "mitdb"]
    valid = sum(int(row["valid_runs"]) for row in primary)
    invalid = sum(int(row["invalid_runs"]) for row in primary)
    lines.append(f"Primary recording `mitdb`: {valid} valid runs, {invalid} invalid runs, across {len(primary)} cells.")
    lines.append("Invalid runs stay in the raw files and are left out of the medians below.")
    lines.append("")
    lines.append("Cell medians of post-fold staleness p95 (ms) and frame-FIFO discards:")
    lines.append("")
    lines.append("| Ratio | Capacity | Policy | Staleness p95 median [min, max] | Discards median [min, max] | Max occupancy | Hard-cap |")
    lines.append("| --- | --- | --- | --- | --- | --- | --- |")
    for row in primary:
        lines.append(
            f"| {row['offered_load_ratio']} | {row['frame_capacity']} | {LABEL[row['policy']]} | "
            f"{float(row['staleness_p95_median']):.1f} [{float(row['staleness_p95_min']):.1f}, {float(row['staleness_p95_max']):.1f}] | "
            f"{float(row['discard_median']):.0f} [{float(row['discard_min']):.0f}, {float(row['discard_max']):.0f}] | "
            f"{float(row['max_occupancy_median']):.0f} | {float(row['hard_cap_median']):.0f} |"
        )
    lines.append("")
    lines.append("Policy order by median staleness p95, then by median discards. Equal medians keep the fixed policy order and are ties.")
    lines.append("")
    by_cell = defaultdict(list)
    for row in primary:
        by_cell[(float(row["offered_load_ratio"]), int(row["frame_capacity"]))].append(row)
    orders = []
    for key in sorted(by_cell):
        group = by_cell[key]
        by_stale = sorted(group, key=lambda row: (float(row["staleness_p95_median"]), ORDER.index(row["policy"])))
        by_drop = sorted(group, key=lambda row: (float(row["discard_median"]), ORDER.index(row["policy"])))
        stale_order = tuple(row["policy"] for row in by_stale)
        drop_order = tuple(row["policy"] for row in by_drop)
        orders.append((key, stale_order, drop_order))
        lines.append(
            f"- Ratio {key[0]:.2f}, capacity {key[1]}: staleness order "
            + ", ".join(LABEL[p] for p in stale_order)
            + ". Discard order "
            + ", ".join(LABEL[p] for p in drop_order)
            + "."
        )
    stale_orders = {item[1] for item in orders}
    drop_orders = {item[2] for item in orders}
    lines.append("")
    lines.append(
        f"Distinct staleness orders across the mitdb matrix: {len(stale_orders)}. "
        f"Distinct discard orders: {len(drop_orders)}."
    )
    if len(stale_orders) > 1 or len(drop_orders) > 1:
        lines.append("The order is not the same in every cell. That change is part of the result.")
    subset = [row for row in rows if row["dataset"] == "gwosc"]
    lines.append("")
    if subset:
        lines.append(f"Second recording `gwosc`: {len(subset)} cells (ratios 0.5, 1.0, 3.0, capacity 8).")
        for row in subset:
            lines.append(
                f"- ratio {row['offered_load_ratio']} {LABEL[row['policy']]}: "
                f"staleness p95 {float(row['staleness_p95_median']):.1f} ms, "
                f"discards {float(row['discard_median']):.0f}."
            )
    else:
        lines.append("No gwosc rows were in the summary.")
    lines.append("")

    def series(capacity: int, metric: str):
        for policy in ORDER:
            xs, ys = [], []
            for row in primary:
                if int(row["frame_capacity"]) == capacity and row["policy"] == policy:
                    xs.append(float(row["offered_load_ratio"]))
                    ys.append(float(row[metric]))
            yield policy, xs, ys

    fig, ax = plt.subplots(figsize=(6.4, 3.6))
    for policy, xs, ys in series(8, "discard_median"):
        ax.plot(xs, ys, marker="o", color=COLOR[policy], label=LABEL[policy])
    ax.set_xlabel("Offered-load ratio")
    ax.set_ylabel("Frame-FIFO discards (median)")
    ax.set_title("Capacity 8, mitdb")
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(FIG / "Fig_E1_discard_vs_ratio.png", dpi=160)
    plt.close(fig)

    fig, ax = plt.subplots(figsize=(6.4, 3.6))
    for policy, xs, ys in series(8, "staleness_p95_median"):
        ax.plot(xs, ys, marker="o", color=COLOR[policy], label=LABEL[policy])
    ax.set_xlabel("Offered-load ratio")
    ax.set_ylabel("Post-fold staleness p95 (ms)")
    ax.set_title("Capacity 8, mitdb")
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(FIG / "Fig_E1_staleness_vs_ratio.png", dpi=160)
    plt.close(fig)

    fig, axes = plt.subplots(1, 2, figsize=(7.2, 3.4))
    # E1 sends 3000 datagrams. At ratio 1.5 the run lasts 2.5, 1.25, and
    # 0.625 s for capacities 8, 16, and 32. Panel (a) divides p95 by that
    # length so a pure run-length effect is flat.
    for policy in ORDER:
        rate_pairs = []
        drop_pairs = []
        for row in primary:
            if abs(float(row["offered_load_ratio"]) - 1.5) < 1e-6 and row["policy"] == policy:
                capacity = int(row["frame_capacity"])
                duration_s = 2.5 * (8 / capacity)
                rate_pairs.append((capacity, float(row["staleness_p95_median"]) / duration_s))
                drop_pairs.append((capacity, float(row["discard_median"])))
        rate_pairs.sort()
        drop_pairs.sort()
        axes[0].plot(
            [x for x, _ in rate_pairs], [y for _, y in rate_pairs],
            marker="o", color=COLOR[policy], label=LABEL[policy],
        )
        axes[1].plot(
            [x for x, _ in drop_pairs], [y for _, y in drop_pairs],
            marker="o", color=COLOR[policy], label=LABEL[policy],
        )
    for ax, ylabel, title in (
        (axes[0], "Staleness p95 / run length (ms/s)", "(a)"),
        (axes[1], "Frame-FIFO discards", "(b)"),
    ):
        ax.set_xticks([8, 16, 32])
        ax.set_xlabel("FIFO capacity (packets)")
        ax.set_ylabel(ylabel)
        ax.set_title(title)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(
        handles, labels, loc="lower center", ncol=4, frameon=False,
        fontsize=7, bbox_to_anchor=(0.5, -0.02),
    )
    fig.tight_layout(rect=(0, 0.08, 1, 1))
    fig.savefig(FIG / "Fig_E1_capacity.png", dpi=300)
    plt.close(fig)

    fig, ax = plt.subplots(figsize=(6.2, 3.6))
    for policy in ORDER:
        xs, ys = [], []
        for row in primary:
            if row["policy"] == policy:
                xs.append(float(row["discard_median"]))
                ys.append(float(row["staleness_p95_median"]))
        ax.scatter(xs, ys, s=28, color=COLOR[policy], label=LABEL[policy])
    ax.set_xlabel("Frame-FIFO discards (median)")
    ax.set_ylabel("Post-fold staleness p95 (ms)")
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(FIG / "Fig_E1_discard_vs_staleness.png", dpi=160)
    plt.close(fig)

    ratios = sorted({float(row["offered_load_ratio"]) for row in primary})
    fig, axes = plt.subplots(1, 3, figsize=(9.2, 3.2), sharey=True)
    for ax, capacity in zip(axes, (8, 16, 32)):
        grid = []
        for policy in ORDER:
            grid.append([
                next(
                    (float(row["staleness_p95_median"]) for row in primary
                     if row["policy"] == policy and int(row["frame_capacity"]) == capacity
                     and abs(float(row["offered_load_ratio"]) - ratio) < 1e-6),
                    float("nan"),
                )
                for ratio in ratios
            ])
        image = ax.imshow(grid, aspect="auto", cmap="viridis")
        ax.set_yticks(range(len(ORDER)), [LABEL[p] for p in ORDER], fontsize=7)
        ax.set_xticks(range(len(ratios)), [f"{r:g}" for r in ratios], fontsize=7, rotation=45)
        ax.set_title(f"Capacity {capacity}")
        ax.set_xlabel("Ratio")
    fig.colorbar(image, ax=axes, fraction=0.04, label="Staleness p95 (ms)")
    fig.savefig(FIG / "Fig_E1_heatmap.png", dpi=160, bbox_inches="tight")
    plt.close(fig)

    raw = _ROOT / "measurements" / "ist" / "E1_rate_capacity" / "raw"
    fig, ax = plt.subplots(figsize=(6.4, 3.4))
    plotted = False
    for policy in ORDER:
        path = raw / f"mitdb_r2.00_c8_{policy}_rep1.json"
        if not path.is_file():
            continue
        run = json.loads(path.read_text(encoding="utf-8"))
        ticks = [row for row in run.get("ticks", []) if "occupancy_before" in row]
        if not ticks:
            continue
        ax.plot(
            [row["t_ms"] / 1000.0 for row in ticks],
            [row["occupancy_before"] for row in ticks],
            color=COLOR[policy], label=LABEL[policy], lw=1.0,
        )
        plotted = True
    if plotted:
        ax.set_xlabel("Time from consumer start (s)")
        ax.set_ylabel("Frame-FIFO occupancy")
        ax.set_title("mitdb, ratio 2, capacity 8, repeat 1")
        ax.legend(fontsize=8)
        fig.tight_layout()
        fig.savefig(FIG / "Fig_E1_occupancy.png", dpi=160)
    plt.close(fig)
    return lines


def _e2(plt) -> list[str]:
    rows = _load_dir(_ROOT / "measurements" / "ist" / "E2_burst_robustness" / "raw")
    lines = ["# E2 burst seeds", ""]
    if not rows:
        lines.append("E2 raw files are not on disk.")
        return lines
    valid = [row for row in rows if row.get("valid")]
    lines.append(
        f"Raw runs {len(rows)}, valid {len(valid)}, invalid {len(rows) - len(valid)}. "
        "Each seed is one workload. The three executions of a seed are repeats."
    )
    lines.append("Payloads are synthetic. `workload.data_status` is `synthetic`.")
    lines.append("")
    by_seed = defaultdict(lambda: defaultdict(list))
    for row in valid:
        by_seed[int(row["seed"])][row["policy"]].append(row)
    lines.append("| Seed | Policy | Staleness p95 median | Staleness max median | Discards median |")
    lines.append("| --- | --- | --- | --- | --- |")
    rank_of = {}
    for seed in sorted(by_seed):
        medians = []
        for policy in ORDER:
            group = by_seed[seed].get(policy, [])
            if not group:
                continue
            stale = _median([float(row["latency"]["staleness_p95_ms"]) for row in group])
            mx = _median([float(row["latency"]["staleness_max_ms"]) for row in group])
            drops = _median([float(row["discard"]["frame_dropped"]) for row in group])
            medians.append((stale, policy))
            lines.append(f"| {seed} | {LABEL[policy]} | {stale:.1f} | {mx:.1f} | {drops:.0f} |")
        medians.sort(key=lambda item: (item[0], ORDER.index(item[1])))
        rank_of[seed] = tuple(policy for _stale, policy in medians)
    lines.append("")
    counts = defaultdict(int)
    for order in rank_of.values():
        counts[order] += 1
    lines.append("Staleness order by seed (low median p95 first), and how many seeds share that order:")
    lines.append("")
    for order, count in sorted(counts.items(), key=lambda item: -item[1]):
        lines.append(f"- {count} seed(s): " + ", ".join(LABEL[p] for p in order))
    lines.append("")
    if 11 in rank_of:
        same = sum(1 for order in rank_of.values() if order == rank_of[11])
        lines.append(f"Seeds whose staleness order matches seed 11: {same} / {len(rank_of)}.")
    lines.append("")

    fig, ax = plt.subplots(figsize=(6.6, 3.6))
    seeds = sorted(by_seed)
    for policy in ORDER:
        ys = []
        for seed in seeds:
            group = by_seed[seed].get(policy, [])
            ys.append(_median([float(row["latency"]["staleness_p95_ms"]) for row in group]) if group else float("nan"))
        ax.plot(seeds, ys, marker="o", color=COLOR[policy], label=LABEL[policy])
    ax.set_xlabel("Seed")
    ax.set_ylabel("Post-fold staleness p95 (ms)")
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(FIG / "Fig_E2_staleness_by_seed.png", dpi=160)
    plt.close(fig)

    fig, ax = plt.subplots(figsize=(6.6, 3.6))
    for policy in ORDER:
        ys = []
        for seed in seeds:
            group = by_seed[seed].get(policy, [])
            ys.append(_median([float(row["discard"]["frame_dropped"]) for row in group]) if group else float("nan"))
        ax.plot(seeds, ys, marker="o", color=COLOR[policy], label=LABEL[policy])
    ax.set_xlabel("Seed")
    ax.set_ylabel("Frame-FIFO discards")
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(FIG / "Fig_E2_discards_by_seed.png", dpi=160)
    plt.close(fig)
    return lines


def _e3(plt) -> list[str]:
    rows = _load_dir(_ROOT / "measurements" / "ist" / "E3_observer_effect" / "raw")
    lines = ["# E3 observer effect", ""]
    if not rows:
        lines.append("E3 raw files are not on disk.")
        return lines
    valid = [row for row in rows if row.get("valid")]
    lines.append(f"Raw runs {len(rows)}, valid {len(valid)}, invalid {len(rows) - len(valid)}.")
    lines.append("The dashboard under test is the one in this working tree. Earlier software versions are not used as a substitute.")
    lines.append("")
    lines.append("| Mode | Policy | Staleness p95 median | Discards median | Parser pkt/s median | Process CPU median | Polls median | Request p50 ms |")
    lines.append("| --- | --- | --- | --- | --- | --- | --- | --- |")
    grouped = defaultdict(list)
    for row in valid:
        grouped[(row["mode"], row["policy"])].append(row)
    mode_order = ["headless", "connected_idle", "poll_1hz", "poll_4hz", "poll_8hz"]
    for mode in mode_order:
        for policy in ("drop_oldest", "unbounded"):
            group = grouped.get((mode, policy), [])
            if not group:
                continue
            lines.append(
                f"| {mode} | {LABEL[policy]} | "
                f"{_median([float(r['latency']['staleness_p95_ms']) for r in group]):.1f} | "
                f"{_median([float(r['discard']['frame_dropped']) for r in group]):.0f} | "
                f"{_median([float(r['parser_packets_per_s']) for r in group]):.1f} | "
                f"{_median([float(r['cpu']['process_cpu_cores'] or 0) for r in group]):.3f} | "
                f"{_median([float(r['dashboard']['requests']) for r in group]):.0f} | "
                f"{_median([float(r['dashboard']['request_latency_ms_p50'] or 0) for r in group]):.2f} |"
            )
    lines.append("")
    head = grouped.get(("headless", "drop_oldest"), [])
    fast = grouped.get(("poll_8hz", "drop_oldest"), [])
    if head and fast:
        h = _median([float(r["latency"]["staleness_p95_ms"]) for r in head])
        f = _median([float(r["latency"]["staleness_p95_ms"]) for r in fast])
        hd = _median([float(r["discard"]["frame_dropped"]) for r in head])
        fd = _median([float(r["discard"]["frame_dropped"]) for r in fast])
        lines.append(
            f"drop-oldest, headless versus 8 Hz: staleness p95 median {h:.1f} ms versus {f:.1f} ms; "
            f"discards {hd:.0f} versus {fd:.0f}."
        )
    lines.append("")
    fig, ax = plt.subplots(figsize=(6.6, 3.5))
    for policy in ("drop_oldest", "unbounded"):
        ys = []
        for mode in mode_order:
            group = grouped.get((mode, policy), [])
            ys.append(_median([float(r["latency"]["staleness_p95_ms"]) for r in group]) if group else float("nan"))
        ax.plot(range(len(mode_order)), ys, marker="o", color=COLOR[policy], label=LABEL[policy])
    ax.set_xticks(range(len(mode_order)), mode_order, rotation=20, ha="right")
    ax.set_ylabel("Post-fold staleness p95 (ms)")
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(FIG / "Fig_E3_staleness_vs_poll.png", dpi=160)
    plt.close(fig)

    fig, ax = plt.subplots(figsize=(6.6, 3.5))
    for policy in ("drop_oldest", "unbounded"):
        ys = []
        for mode in mode_order:
            group = grouped.get((mode, policy), [])
            ys.append(_median([float(r["discard"]["frame_dropped"]) for r in group]) if group else float("nan"))
        ax.plot(range(len(mode_order)), ys, marker="o", color=COLOR[policy], label=LABEL[policy])
    ax.set_xticks(range(len(mode_order)), mode_order, rotation=20, ha="right")
    ax.set_ylabel("Frame-FIFO discards")
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(FIG / "Fig_E3_discards_vs_poll.png", dpi=160)
    plt.close(fig)
    return lines


def _e4(plt) -> list[str]:
    path = _ROOT / "measurements" / "ist" / "E4_measurement_validation" / "oracle_results.json"
    if not path.is_file():
        return ["# E4", "", "E4 results are not on disk."]
    report = json.loads(path.read_text(encoding="utf-8"))
    fig, ax = plt.subplots(figsize=(4.2, 2.6))
    ax.bar(["passed", "failed"], [report["passed"], report["failed"]], color=["#1e8449", "#922b21"])
    ax.set_ylabel("Assertions")
    ax.set_title("Measurement-contract oracle")
    fig.tight_layout()
    fig.savefig(FIG / "Fig_E4_oracle.png", dpi=160)
    plt.close(fig)
    return [
        "# E4",
        "",
        f"Assertions passed {report['passed']}, failed {report['failed']}.",
        "The full expected/observed table is `research/ist_migration/E4_validation_report.md`.",
        "",
    ]


def _audit(parts: dict[str, list[str]]) -> None:
    def count(path: Path) -> tuple[int, int]:
        rows = _load_dir(path)
        valid = sum(1 for row in rows if row.get("valid"))
        return len(rows), valid

    e1 = count(_ROOT / "measurements" / "ist" / "E1_rate_capacity" / "raw")
    e2 = count(_ROOT / "measurements" / "ist" / "E2_burst_robustness" / "raw")
    e3 = count(_ROOT / "measurements" / "ist" / "E3_observer_effect" / "raw")
    e4 = _ROOT / "measurements" / "ist" / "E4_measurement_validation" / "oracle_results.json"
    e4_ok = False
    if e4.is_file():
        e4_ok = bool(json.loads(e4.read_text(encoding="utf-8")).get("ok"))
    lines = [
        "# IST migration audit after the server runs",
        "",
        "This file records what was executed. It is not a claim that a manuscript is ready to submit.",
        "",
        "## Executed",
        "",
        f"- E1 raw files {e1[0]}, valid {e1[1]}.",
        f"- E2 raw files {e2[0]}, valid {e2[1]}.",
        f"- E3 raw files {e3[0]}, valid {e3[1]}.",
        f"- E4 oracle ok: {e4_ok}.",
        "",
        "## Not done",
        "",
        "- The IST manuscript in `paper/ist/` has not been written from these results.",
        "- No Zenodo DOI was created.",
        "- Do not describe the paper as ready for Information and Software Technology while the manuscript and any incomplete cell are still open.",
        "",
        "## Figure files",
        "",
    ]
    for path in sorted(FIG.glob("*.png")):
        lines.append(f"- `{path.relative_to(_ROOT).as_posix()}`")
    lines.append("")
    (NOTES / "final_audit.md").write_text("\n".join(lines), encoding="utf-8")


def main() -> int:
    FIG.mkdir(parents=True, exist_ok=True)
    NOTES.mkdir(parents=True, exist_ok=True)
    plt = _style()
    parts = {
        "E1_analysis.md": _e1(plt),
        "E2_analysis.md": _e2(plt),
        "E3_analysis.md": _e3(plt),
    }
    for name, lines in parts.items():
        (NOTES / name).write_text("\n".join(lines) + "\n", encoding="utf-8")
        print(f"wrote {name}", flush=True)
    _e4(plt)
    _audit(parts)
    print("analysis done", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
