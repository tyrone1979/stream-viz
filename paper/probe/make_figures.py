"""Main-text figures, drawn from the JSON records.

    python paper/probe/make_figures.py measurements/runs/contract measurements/runs/overload ...
"""

from __future__ import annotations

import argparse
import json
import os
from collections import defaultdict

import matplotlib.pyplot as plt
import numpy as np
from matplotlib.colors import LogNorm
from matplotlib.lines import Line2D

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "figures")

SYSTEMS = [
    ("kafka", "Kafka"),
    ("nats-js", "NATS JS"),
    ("nats-core", "NATS core"),
    ("etcd", "etcd"),
    ("redis", "Redis"),
    ("amqp", "RabbitMQ"),
    ("mqtt-qos0", "MQTT QoS0"),
    ("mqtt-qos1", "MQTT QoS1"),
    ("rocketmq", "RocketMQ"),
    ("flink", "Flink"),
    ("spark", "Spark"),
]
POLICIES = [
    ("drop_oldest", "drop-oldest", "#1f4e79"),
    ("drop_newest", "drop-newest", "#c47b2b"),
    ("block", "block", "#2e7d4f"),
    ("unbounded", "capped", "#8c4a6b"),
]
CHECKS = [
    "conservation", "no_system_loss", "ordering", "freshness_sla",
    "latency_sla", "recovery", "view_consistency", "fold_liveness",
]


def load(dirs):
    records = []
    for directory in dirs:
        for name in sorted(os.listdir(directory)):
            if not name.endswith(".json") or name == "index.json":
                continue
            with open(os.path.join(directory, name), encoding="utf-8") as f:
                record = json.load(f)
            if record.get("status") == "ok":
                records.append(record)
    return records


def name_of(record):
    return record["spec"].get("label") or record["spec"]["sut"]


def synthetic(records):
    out = []
    for record in records:
        load_spec = record["spec"].get("load") or {}
        if load_spec.get("dataset_path"):
            continue
        if name_of(record).endswith("-healthy"):
            continue
        out.append(record)
    return out


def mean(values):
    values = list(values)
    return sum(values) / len(values) if values else float("nan")


def select(records, system, policy=None, rate=None, capacity=None, mutant=False):
    chosen = []
    for record in records:
        if name_of(record) != system:
            continue
        if bool(record["spec"].get("mutant")) != mutant:
            continue
        if policy and record["spec"]["sink"]["policy"] != policy:
            continue
        if rate is not None and record["spec"]["load"]["rate"] != rate:
            continue
        if capacity is not None and record["spec"]["sink"]["capacity"] != capacity:
            continue
        chosen.append(record)
    return chosen


def annotate(ax, matrix, fmt="{:.0f}", dark=55):
    for i in range(matrix.shape[0]):
        for j in range(matrix.shape[1]):
            value = matrix[i, j]
            if np.isnan(value):
                text = ""
            else:
                text = fmt.format(value)
            color = "white" if (not np.isnan(value) and value >= dark) else "#1b1f24"
            ax.text(j, i, text, ha="center", va="center", fontsize=6.5, color=color)


def style_heatmap(ax, rows, cols, title):
    ax.set_xticks(range(len(cols)))
    ax.set_xticklabels(cols, fontsize=7.5, rotation=30, ha="right")
    ax.set_yticks(range(len(rows)))
    ax.set_yticklabels(rows, fontsize=7.5)
    ax.set_title(title, fontsize=9, pad=6)
    ax.tick_params(length=0)
    for spine in ax.spines.values():
        spine.set_visible(False)


def fig_contract(records):
    records = [r for r in synthetic(records) if not r["spec"].get("mutant")
               and r["spec"]["load"]["rate"] == 200 and r["spec"]["sink"]["capacity"] == 8]
    loss = np.full((len(SYSTEMS), len(POLICIES)), np.nan)
    p95 = np.full((len(SYSTEMS), len(POLICIES)), np.nan)
    for i, (system, _label) in enumerate(SYSTEMS):
        for j, (policy, _name, _color) in enumerate(POLICIES):
            chosen = select(records, system, policy, 200, 8)
            if not chosen:
                continue
            loss[i, j] = mean(100 * r["metrics"]["loss_rate"] for r in chosen)
            p95[i, j] = mean(r["metrics"]["p95_staleness_ms"] for r in chosen)

    fig, axes = plt.subplots(1, 2, figsize=(10.4, 4.6), gridspec_kw={"width_ratios": [1.15, 1]})
    labels = [label for _key, label in SYSTEMS]
    policy_labels = [name for _key, name, _color in POLICIES]

    # The contract loss sits in a few percent. A 0-100 scale paints every cell
    # the same pale colour and hides the only differences the campaign measured.
    loss_max = float(np.nanmax(loss)) if np.isfinite(loss).any() else 1.0
    loss_vmax = max(5.0, float(np.ceil(loss_max)))
    im0 = axes[0].imshow(loss, cmap="YlOrRd", vmin=0, vmax=loss_vmax, aspect="auto")
    annotate(axes[0], loss, "{:.1f}", dark=0.55 * loss_vmax)
    style_heatmap(axes[0], labels, policy_labels, "loss at 200 samples/s (%)")
    fig.colorbar(im0, ax=axes[0], fraction=0.046, pad=0.03)

    stale_max = float(np.nanmax(p95)) if np.isfinite(p95).any() else 50.0
    if stale_max <= 80:
        im1 = axes[1].imshow(p95, cmap="YlGnBu", vmin=0, vmax=max(40.0, stale_max), aspect="auto")
        annotate(axes[1], p95, "{:.0f}", dark=0.62 * max(40.0, stale_max))
    else:
        im1 = axes[1].imshow(p95, cmap="YlGnBu", norm=LogNorm(vmin=8, vmax=max(50, stale_max)),
                             aspect="auto")
        annotate(axes[1], p95, "{:.0f}", dark=80)
    style_heatmap(axes[1], labels, policy_labels, "p95 staleness at 200 samples/s (ms)")
    fig.colorbar(im1, ax=axes[1], fraction=0.046, pad=0.03)

    for ax, tag in zip(axes, "ab"):
        ax.text(-0.08, 1.04, tag, transform=ax.transAxes, fontsize=11, fontweight="bold")
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, "contract_heatmap.png"), dpi=180)
    fig.savefig(os.path.join(OUT, "contract_heatmap.pdf"))
    plt.close(fig)


def fig_overload(records):
    records = [r for r in synthetic(records) if not r["spec"].get("mutant")
               and r["spec"]["sink"]["capacity"] == 8]
    rates = [200, 400, 800, 1600]
    labels = [label for _key, label in SYSTEMS]
    policy_labels = [name for _key, name, _color in POLICIES]

    loss_rate = np.full((len(SYSTEMS), len(rates)), np.nan)
    stale = np.full((len(SYSTEMS), len(POLICIES)), np.nan)
    loss_pol = np.full((len(SYSTEMS), len(POLICIES)), np.nan)
    for i, (system, _label) in enumerate(SYSTEMS):
        for j, rate in enumerate(rates):
            chosen = select(records, system, "drop_oldest", rate, 8)
            if chosen:
                loss_rate[i, j] = mean(100 * r["metrics"]["loss_rate"] for r in chosen)
        for j, (policy, _name, _color) in enumerate(POLICIES):
            chosen = select(records, system, policy, 1600, 8)
            if chosen:
                stale[i, j] = mean(r["metrics"]["p95_staleness_ms"] for r in chosen)
                loss_pol[i, j] = mean(100 * r["metrics"]["loss_rate"] for r in chosen)

    fig, axes = plt.subplots(2, 2, figsize=(10.6, 8.2))

    im = axes[0, 0].imshow(loss_rate, cmap="YlOrRd", vmin=0, vmax=100, aspect="auto")
    annotate(axes[0, 0], loss_rate, "{:.0f}", dark=55)
    style_heatmap(axes[0, 0], labels, [str(r) for r in rates], "drop-oldest loss (%)")
    axes[0, 0].set_xlabel("offered rate (samples/s)", fontsize=8)
    fig.colorbar(im, ax=axes[0, 0], fraction=0.046, pad=0.03)

    im = axes[0, 1].imshow(loss_pol, cmap="YlOrRd", vmin=0, vmax=100, aspect="auto")
    annotate(axes[0, 1], loss_pol, "{:.0f}", dark=55)
    style_heatmap(axes[0, 1], labels, policy_labels, "loss at 1600 samples/s (%)")
    fig.colorbar(im, ax=axes[0, 1], fraction=0.046, pad=0.03)

    # Lines and points: loss against rate, one line per policy, median across
    # the systems whose publisher reached the nominal rate.
    reached = {"kafka", "nats-js", "redis", "amqp", "mqtt-qos0", "rocketmq", "flink"}
    for policy, label, color in POLICIES:
        xs, ys = [], []
        for rate in rates:
            vals = []
            for system in reached:
                chosen = select(records, system, policy, rate, 8)
                vals.extend(100 * r["metrics"]["loss_rate"] for r in chosen)
            if vals:
                xs.append(rate)
                ys.append(float(np.median(vals)))
        axes[1, 0].plot(xs, ys, color=color, lw=1.6, marker="o", ms=5, label=label)
    axes[1, 0].set_title("median loss, publishers that reached the rate", fontsize=9)
    axes[1, 0].set_xlabel("offered rate (samples/s)", fontsize=8)
    axes[1, 0].set_ylabel("loss (%)", fontsize=8)
    axes[1, 0].set_xticks(rates)
    axes[1, 0].grid(alpha=0.25, lw=0.6)
    axes[1, 0].legend(frameon=False, fontsize=7.5, loc="upper left")

    for policy, label, color in POLICIES:
        xs, ys = [], []
        for rate in rates:
            vals = []
            for system in reached:
                chosen = select(records, system, policy, rate, 8)
                vals.extend(r["metrics"]["p95_staleness_ms"] for r in chosen)
            if vals:
                xs.append(rate)
                ys.append(float(np.median(vals)))
        axes[1, 1].plot(xs, ys, color=color, lw=1.6, marker="o", ms=5, label=label)
    axes[1, 1].set_yscale("log")
    axes[1, 1].set_title("median p95 staleness, same systems", fontsize=9)
    axes[1, 1].set_xlabel("offered rate (samples/s)", fontsize=8)
    axes[1, 1].set_ylabel("p95 staleness (ms)", fontsize=8)
    axes[1, 1].set_xticks(rates)
    axes[1, 1].grid(alpha=0.25, lw=0.6)
    axes[1, 1].legend(frameon=False, fontsize=7.5, loc="upper left")

    for ax, tag in zip(axes.flat, "abcd"):
        ax.text(-0.08, 1.04, tag, transform=ax.transAxes, fontsize=11, fontweight="bold")
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, "overload_panels.png"), dpi=180)
    fig.savefig(os.path.join(OUT, "overload_panels.pdf"))
    plt.close(fig)

    # Staleness heatmap kept as its own panel set in the supplement caller.
    fig, ax = plt.subplots(figsize=(6.4, 4.8))
    im = ax.imshow(stale, cmap="YlGnBu", norm=LogNorm(vmin=10, vmax=max(20, np.nanmax(stale))),
                   aspect="auto")
    annotate(ax, stale, "{:.0f}", dark=400)
    style_heatmap(ax, labels, policy_labels, "p95 staleness at 1600 samples/s (ms)")
    fig.colorbar(im, ax=ax, fraction=0.046, pad=0.03)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, "staleness_heatmap.png"), dpi=180)
    fig.savefig(os.path.join(OUT, "staleness_heatmap.pdf"))
    plt.close(fig)


def fig_detection(records):
    mutants = [r for r in records if r["spec"].get("mutant")]
    faults = sorted({name_of(r) for r in mutants})
    matrix = np.zeros((len(faults), len(CHECKS)))
    for i, fault in enumerate(faults):
        chosen = [r for r in mutants if name_of(r) == fault]
        for j, check in enumerate(CHECKS):
            hits = 0
            for record in chosen:
                fired = [c["name"] for c in record["checks"]
                         if not c["passed"] and not c["advisory"]]
                if check in fired:
                    hits += 1
            matrix[i, j] = hits / max(1, len(chosen))

    fig, ax = plt.subplots(figsize=(10.2, 6.4))
    # A 0/1 heatmap is almost empty, so the figure marks only the checks that
    # fired and leaves the silent cells blank.
    ax.set_xlim(-0.5, len(CHECKS) - 0.5)
    ax.set_ylim(len(faults) - 0.5, -0.5)
    for i in range(len(faults)):
        for j in range(len(CHECKS)):
            ax.add_patch(plt.Rectangle((j - 0.5, i - 0.5), 1, 1,
                                       facecolor="#f4f1ea" if (i + j) % 2 == 0 else "#ffffff",
                                       edgecolor="#e4ddd0", linewidth=0.4))
            if matrix[i, j] > 0:
                ax.scatter(j, i, s=78, facecolor="#9b2c2c", edgecolor="#9b2c2c", zorder=3)
    ax.set_xticks(range(len(CHECKS)))
    ax.set_xticklabels(CHECKS, fontsize=7.5, rotation=30, ha="right")
    ax.set_yticks(range(len(faults)))
    ax.set_yticklabels(faults, fontsize=7.5)
    ax.set_title("checks that fired on each planted fault", fontsize=10)
    ax.tick_params(length=0)
    for spine in ax.spines.values():
        spine.set_visible(False)
    ax.scatter([], [], s=78, facecolor="#9b2c2c", edgecolor="#9b2c2c", label="check fired")
    ax.legend(frameon=False, fontsize=8, loc="upper center", bbox_to_anchor=(0.5, -0.18), ncol=1)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, "detection_heatmap.png"), dpi=180)
    fig.savefig(os.path.join(OUT, "detection_heatmap.pdf"))
    plt.close(fig)


def fig_recordings(synthetic_records, mitdb, skab):
    fig, axes = plt.subplots(1, 2, figsize=(10.4, 4.4))
    series = [
        ("synthetic", synthetic_records, "#1f4e79", "o"),
        ("MIT-BIH 100", mitdb, "#c47b2b", "s"),
        ("SKAB valve 1", skab, "#2e7d4f", "D"),
    ]
    xs = np.arange(len(SYSTEMS))
    for ax, metric, ylabel, title in (
        (axes[0], "loss", "loss (%)", "loss on the same contract"),
        (axes[1], "p95", "p95 staleness (ms)", "staleness on the same contract"),
    ):
        for label, records, color, marker in series:
            ys = []
            for system, _name in SYSTEMS:
                chosen = [r for r in records if name_of(r) == system
                          and not r["spec"].get("mutant")
                          and r["spec"]["sink"]["policy"] == "drop_oldest"
                          and r["spec"]["sink"]["capacity"] == 8
                          and r["spec"]["load"]["rate"] == 200]
                if metric == "loss":
                    ys.append(mean(100 * r["metrics"]["loss_rate"] for r in chosen) if chosen else np.nan)
                else:
                    ys.append(mean(r["metrics"]["p95_staleness_ms"] for r in chosen) if chosen else np.nan)
            ax.plot(xs, ys, color=color, lw=1.2, marker=marker, ms=5.5, label=label)
        ax.set_xticks(xs)
        ax.set_xticklabels([name for _key, name in SYSTEMS], rotation=35, ha="right", fontsize=7.5)
        ax.set_ylabel(ylabel, fontsize=8)
        ax.set_title(title, fontsize=9)
        ax.grid(alpha=0.25, lw=0.6)
        ax.legend(frameon=False, fontsize=7.5)
        finite = [y for line in ax.lines for y in line.get_ydata() if np.isfinite(y)]
        if finite and max(finite) <= 80:
            ax.set_ylim(0, max(finite) * 1.18)
        elif metric == "p95":
            ax.set_yscale("log")
    for ax, tag in zip(axes, "ab"):
        ax.text(-0.08, 1.04, tag, transform=ax.transAxes, fontsize=11, fontweight="bold")
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, "recording_compare.png"), dpi=180)
    fig.savefig(os.path.join(OUT, "recording_compare.pdf"))
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("dirs", nargs="+")
    parser.add_argument("--mitdb", default="")
    parser.add_argument("--skab", default="")
    args = parser.parse_args()
    os.makedirs(OUT, exist_ok=True)
    records = load(args.dirs)
    fig_contract(records)
    fig_overload(records)
    fig_detection(records)
    if args.mitdb and args.skab:
        base = [r for r in synthetic(records) if not r["spec"].get("mutant")]
        fig_recordings(base, load([args.mitdb]), load([args.skab]))
    print("figures ->", OUT)


if __name__ == "__main__":
    main()
