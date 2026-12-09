"""Regenerate the paper figures from committed measurement JSON.

Every number plotted here comes from an archived release artefact in
``measurements/``, not from a live run:

    measurements/policy_ablation.json    (Fig. 2, Fig. 3)
    measurements/extreme_scenario.json   (Fig. 5)
    measurements/anomaly_detection.json  (Fig. 6)

The scenario file was produced by ``examples/run_extreme_scenario.py``; the
ablation file by ``examples/run_policy_ablation.py``; the detection/alert file
by ``examples/run_anomaly_eval.py``. Run after any re-measurement:

    python examples/make_figures.py --output paper/figures
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

POLICIES = ["drop_oldest", "drop_newest", "block", "unbounded"]
LABEL = {
    "drop_oldest": "drop-oldest",
    "drop_newest": "drop-newest",
    "block": "block",
    "unbounded": "capped-growth (50×)",
}
# Grayscale-safe and distinguishable when printed: marker shape carries the
# identity, so the figure survives a monochrome reproduction.
STYLE = {
    "drop_oldest": dict(color="#1b6ca8", marker="o", ls="-", label="drop-oldest"),
    "drop_newest": dict(color="#c1440e", marker="s", ls="--", label="drop-newest"),
    "block": dict(color="#5b5b5b", marker="^", ls="-.", label="block"),
    "unbounded": dict(color="#2e7d32", marker="D", ls=":", label="capped-growth (50×)"),
}
DATASET_LABEL = {"mitdb": "MIT-BIH ECG (record 100)", "gwosc": "GW150914 strain"}

plt.rcParams.update({
    "font.size": 8,
    "axes.labelsize": 8,
    "axes.titlesize": 9,
    "legend.fontsize": 7,
    "xtick.labelsize": 7,
    "ytick.labelsize": 7,
    "axes.grid": True,
    "grid.alpha": 0.25,
    "grid.linewidth": 0.5,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "figure.dpi": 160,
    "savefig.bbox": "tight",
})


def _load(path: Path) -> dict:
    with path.open(encoding="utf-8") as fh:
        return json.load(fh)


def _cell(payload: dict, dataset: str, policy: str, delay: float) -> dict | None:
    for cell in payload["summary"]:
        if (cell["dataset"] == dataset and cell["policy"] == policy
                and abs(float(cell["consumer_delay_ms"]) - delay) < 0.5):
            return cell
    return None


def _delays(payload: dict) -> list[float]:
    return sorted({float(c["consumer_delay_ms"]) for c in payload["summary"]})


def _band(ax, x, cell, key, **kw):
    """Plot median with the observed min-max range as a band."""
    stat = cell[key]
    med, lo, hi = stat["median"], stat["min"], stat["max"]
    ax.plot(x, med, **kw)
    ax.fill_between([x - 0.5, x + 0.5], [lo, lo], [hi, hi],
                    color=kw.get("color"), alpha=0.12, linewidth=0)


def figure_staleness(payload: dict, out: Path) -> Path:
    """Fig. 2 -- staleness against the render budget, one panel per domain."""
    delays = _delays(payload)
    fig, axes = plt.subplots(1, 2, figsize=(7.0, 2.9), sharey=True)
    for ax, dataset, tag in zip(axes, ("mitdb", "gwosc"), ("a", "b")):
        for policy in POLICIES:
            xs, meds, los, his = [], [], [], []
            for d in delays:
                cell = _cell(payload, dataset, policy, d)
                if cell is None:
                    continue
                s = cell["latency.staleness_p95_ms"]
                xs.append(d)
                meds.append(s["median"])
                los.append(s["min"])
                his.append(s["max"])
            st = STYLE[policy]
            ax.plot(xs, meds, color=st["color"], marker=st["marker"],
                    ls=st["ls"], ms=4, lw=1.3, label=st["label"])
            ax.errorbar(xs, meds,
                        yerr=[[m - l for m, l in zip(meds, los)],
                              [h - m for m, h in zip(meds, his)]],
                        fmt="none", ecolor=st["color"], elinewidth=0.8,
                        capsize=2, alpha=0.8)
        ax.set_yscale("log")
        ax.set_xticks(delays)
        ax.set_xlabel("injected render cost per frame (ms)")
        ax.set_title(f"({tag}) {DATASET_LABEL[dataset]}")
        ax.set_xlim(min(delays) - 8, max(delays) + 8)
    axes[0].set_ylabel("Post-fold staleness p95 (ms)")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", ncol=4, frameon=False,
               bbox_to_anchor=(0.5, -0.02))
    fig.suptitle("Same load, same discard count, different age of the folded view",
                 y=1.02, fontsize=9)
    fig.tight_layout(rect=(0, 0.06, 1, 0.98))
    path = out / "fig2_staleness_vs_budget.png"
    fig.savefig(path)
    plt.close(fig)
    return path


def figure_cost_of_keeping(payload: dict, out: Path) -> Path:
    """Fig. 3 -- what each policy actually pays: discarded age and per-frame work."""
    delays = _delays(payload)
    fig, axes = plt.subplots(1, 2, figsize=(7.0, 2.9))

    # (a) discarded-age vs staleness: both axes are 'how old is the data'.
    # Points on the diagonal discard data that is as old as what it keeps.
    ax = axes[0]
    zero_drop = []
    for dataset, marker in (("mitdb", "o"), ("gwosc", "x")):
        for policy in POLICIES:
            cell = _cell(payload, dataset, policy, max(delays))
            if cell is None:
                continue
            x = cell["latency.staleness_p95_ms"]["median"]
            y = cell["discard.dropped_age_ms_p95"]["median"]
            st = STYLE[policy]
            if y <= 0:
                # Nothing discarded: park the point at the axis floor and say so.
                zero_drop.append((x, st["color"]))
                continue
            ax.plot(x, y, marker=marker, color=st["color"], ms=5, mew=1.1,
                    ls="none",
                    markerfacecolor="none" if marker == "x" else st["color"])
            if dataset == "mitdb":
                # Label once, under the point; the GW markers sit almost on top.
                ax.annotate(st["label"], (x, y), textcoords="offset points",
                            xytext=(3, -11), fontsize=6.5, color=st["color"])
    for x, color in zero_drop:
        ax.plot(x, 0.6, marker="d", color=color, ms=4, ls="none")
    if zero_drop:
        ax.annotate("capped-growth:\nzero discards", (zero_drop[0][0], 0.6),
                    textcoords="offset points", xytext=(6, 2), fontsize=6.2,
                    color="#2e7d32", va="bottom")
    lo, hi = 3.0, 4000.0
    ax.plot([lo, hi], [lo, hi], color="#999999", lw=0.8, ls="--", zorder=0,
            label="discarded age = displayed age")
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlim(3, 4000)
    ax.set_ylim(0.4, 4000)
    ax.set_xlabel("post-fold staleness p95 (ms)")
    ax.set_ylabel("age of discarded packets, p95 (ms)")
    ax.set_title("(a) back-pressure discards stale data")
    # Filled marker = ECG, cross = GW strain; the dashed line is the reference.
    ax.plot([], [], "o", color="#444444", ms=5, ls="none", label="ECG")
    ax.plot([], [], "x", color="#444444", ms=5, mew=1.1, ls="none", label="GW strain")
    ax.legend(loc="upper left", frameon=False, fontsize=6.5)

    # (b) per-frame work: the cost of never dropping anything.
    ax = axes[1]
    for policy in POLICIES:
        xs, meds = [], []
        for d in delays:
            cell = _cell(payload, "mitdb", policy, d)
            if cell is None:
                continue
            xs.append(d)
            meds.append(cell["frame.packets_per_frame"])
        st = STYLE[policy]
        ax.plot(xs, meds, color=st["color"], marker=st["marker"], ls=st["ls"],
                ms=4, lw=1.3, label=st["label"])
    ax.set_xticks(delays)
    ax.set_xlabel("injected render cost per frame (ms)")
    ax.set_ylabel("packets folded per frame")
    ax.set_title("(b) the price of losing nothing is work per frame")
    ax.legend(loc="upper left", frameon=False)
    ax.set_xlim(min(delays) - 8, max(delays) + 8)

    fig.tight_layout()
    path = out / "fig3_cost_of_keeping.png"
    fig.savefig(path)
    plt.close(fig)
    return path


def _med(value):
    """Cells are either a median/min/max dict or a plain scalar."""
    return value["median"] if isinstance(value, dict) else float(value)


def figure_scenario(payload: dict, out: Path) -> Path:
    """Fig. 4 -- burst/outage deployment: staleness distribution per policy."""
    cells = {c["policy"]: c for c in payload["summary"]}
    fig, ax = plt.subplots(figsize=(4.3, 2.8))
    xs, labels = [], []
    for i, policy in enumerate(POLICIES):
        cell = cells.get(policy)
        if cell is None:
            continue
        p50 = _med(cell["latency.staleness_p50_ms"])
        p95 = _med(cell["latency.staleness_p95_ms"])
        mx = _med(cell["latency.staleness_max_ms"])
        st = STYLE[policy]
        ax.plot([i, i], [p50, mx], color=st["color"], lw=1.0)
        ax.plot(i, p50, marker="o", ms=4, color=st["color"])
        ax.plot(i, p95, marker=st["marker"], ms=5, color=st["color"])
        ax.plot(i, mx, marker="_", ms=7, mew=1.2, color=st["color"])
        xs.append(i)
        labels.append(st["label"])
    ax.set_yscale("log")
    ax.set_xticks(xs)
    ax.set_xticklabels(labels, rotation=28, ha="right")
    ax.set_ylabel("post-fold staleness (ms)")
    ax.set_title("6 sensors, 3x burst, periodic outage", fontsize=8.5)
    # Legend by shape rather than by colour, since colours are per policy.
    ax.plot([], [], "o", color="#444444", ms=4, ls="none", label="p50")
    ax.plot([], [], "s", color="#444444", ms=5, ls="none", label="p95")
    ax.plot([], [], "_", color="#444444", ms=7, mew=1.2, ls="none", label="max")
    ax.legend(loc="upper left", frameon=False, fontsize=6.2)
    fig.tight_layout()
    path = out / "fig5_burst_outage.png"
    fig.savefig(path, bbox_inches="tight", pad_inches=0.18)
    plt.close(fig)
    return path


def figure_gui_pair(shots: list[tuple[Path, str]], out: Path) -> Path:
    """Fig. 4 -- the two dashboard screenshots as one side-by-side plate."""
    from PIL import Image, ImageDraw

    images = [(Image.open(p).convert("RGB"), tag) for p, tag in shots if p.exists()]
    if not images:
        raise FileNotFoundError("no GUI screenshots to compose")
    scale = 0.6
    resized = [(im.resize((int(im.width * scale), int(im.height * scale)),
                          Image.LANCZOS), tag) for im, tag in images]
    pad, gap, strip = 8, 12, 18
    width = sum(im.width for im, _ in resized) + gap * (len(resized) - 1) + 2 * pad
    height = max(im.height for im, _ in resized) + strip + 2 * pad
    plate = Image.new("RGB", (width, height), "white")
    draw = ImageDraw.Draw(plate)
    x = pad
    for im, tag in resized:
        plate.paste(im, (x, pad + strip))
        draw.text((x + 4, pad + 4), tag, fill="#222222")
        x += im.width + gap
    path = out / "fig4_gui_policy_pair.png"
    plate.save(path, optimize=True)
    return path


def figure_architecture(out: Path) -> Path:
    """Fig. 1 -- the pipeline, the two source settings, and where counters sit.

    Drawn rather than screenshotted so four facts stay visible: the two FIFOs
    are separate queues with their own discard counters, the counted unit
    changes at the parser (datagrams before it, display packets after it),
    one consumer drains the frame FIFO, and staleness is stamped after the
    fold. Datagrams other than spectrum and waveform take no frame-FIFO slot
    and are noted at the parser only.
    """
    from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

    fig, ax = plt.subplots(figsize=(7.2, 4.0), layout="constrained")
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 63)
    ax.axis("off")

    def box(x, y, w, h, title, lines=(), colour="#f4f6f8", edge="#4a5568"):
        ax.add_patch(FancyBboxPatch(
            (x, y), w, h, boxstyle="round,pad=0.5,rounding_size=1.0",
            facecolor=colour, edgecolor=edge, linewidth=0.9, zorder=2))
        ax.text(x + w / 2, y + h - 2.6, title, ha="center", va="center",
                fontsize=7.0, zorder=3)
        # Below the arrow line that enters each box at y + h - 6.
        for i, line in enumerate(lines):
            ax.text(x + w / 2, y + h - 6.9 - 2.5 * i, line, ha="center",
                    va="center", fontsize=5.8, color="#4a5568", zorder=3)
        return (x, y, w, h)

    def arrow(p0, p1, colour="#4a5568"):
        ax.add_patch(FancyArrowPatch(
            p0, p1, arrowstyle="-|>", mutation_scale=9, linewidth=1.0,
            color=colour, zorder=1, shrinkA=0, shrinkB=0))

    def tag(x, w, lines, edge, stem=None):
        """A counter note attached above a box; stem is the box's centre."""
        stem = x + w / 2 if stem is None else stem
        ax.plot([stem, stem], [52.0, 53.4], color=edge, lw=0.6,
                linestyle=(0, (2, 2)), zorder=1)
        ax.add_patch(FancyBboxPatch(
            (x, 53.4), w, 5.6, boxstyle="round,pad=0.3,rounding_size=0.8",
            facecolor="white", edgecolor=edge, linewidth=0.6,
            linestyle=(0, (3, 2)), zorder=2))
        for i, line in enumerate(lines):
            ax.text(x + w / 2, 57.4 - 2.3 * i, line, ha="center", va="center",
                    fontsize=5.3, color="#5b6472", zorder=3)

    top, height = 40.0, 12.0
    producer = box(1, top, 12, height, "producer", ["separate process"])
    source = box(20, top, 26, height, "source FIFO", [
        "3000-datagram matrix: same policy, 4096",
        "30 s matrix: drop-oldest, 64",
    ], colour="#fdf1e7", edge="#c1440e")
    parser = box(50, top, 18, height, "parser", ["validate + type",
                                               "datagrams in, packets out"])
    fifo = box(73, top, 24, height, "frame FIFO", [
        "policy under test",
        "capacity C = 8, 16, or 32 packets",
    ], colour="#fdf1e7", edge="#c1440e")

    arrow((producer[0] + producer[2], top + 6), (source[0], top + 6))
    ax.text(17, top + 8.0, "UDP", ha="center", va="bottom", fontsize=5.6,
            color="#4a5568")
    ax.text(16.5, top + 4.2, "loopback", ha="center", va="top", fontsize=5.2,
            color="#4a5568")
    ax.text(16.5, top - 1.2, "sent $-$ received\n= UDP loss", ha="center",
            va="top", fontsize=5.2, color="#5b6472")
    arrow((source[0] + source[2], top + 6), (parser[0], top + 6))
    arrow((parser[0] + parser[2], top + 6), (fifo[0], top + 6))
    tag(source[0], source[2], [
        "source_dropped · source_block_timeout",
        "source_hard_cap  (datagrams)",
    ], "#c1440e")
    tag(parser[0] - 2.5, parser[2] + 5, [
        "spectrum + waveform: one slot each",
        "other datagrams: no slot",
    ], "#4a5568", stem=parser[0] + parser[2] / 2)
    tag(fifo[0], fifo[2], [
        "frame_dropped · frame_block_timeout",
        "frame_hard_cap  (display packets)",
    ], "#c1440e")

    # One consumer drains the frame FIFO; the dashboard reads a cached copy.
    consumer = box(30, 9, 26, 15, "consumer (only reader)", [
        "drain, then fold into the view",
        "injected service time per tick",
    ], colour="#eaf2f8", edge="#1b6ca8")
    dashboard = box(62, 9, 28, 15, "dashboard", [
        "when enabled, reads a",
        "cached copy of the view",
    ], colour="#eef5ee", edge="#2e7d32")
    ax.plot([fifo[0] + 5, fifo[0] + 5, consumer[0] + 5],
            [top, 31.5, 31.5], color="#4a5568", lw=1.0, zorder=1)
    arrow((consumer[0] + 5, 31.5), (consumer[0] + 5, consumer[1] + consumer[3]))
    arrow((consumer[0] + consumer[2], consumer[1] + 7.5),
          (dashboard[0], dashboard[1] + 7.5))

    ax.text(consumer[0] + consumer[2] / 2, 5.0,
            "staleness stamped when the fold finishes",
            ha="center", va="center", fontsize=6.0, color="#1b6ca8")
    ax.text(50, 1.2,
            "Frame-chain identity: in = displayed + discards + shutdown "
            "discards + residual occupancy. A run that does not close is "
            "excluded.",
            ha="center", va="center", fontsize=5.4, color="#5b6472")

    ax.text(50, 61.0,
            "StreamViz pipeline: where loss is counted and freshness is stamped",
            ha="center", va="center", fontsize=8.0)

    path = out / "fig1_architecture.png"
    fig.savefig(path, dpi=400)
    # Vector copy for the manuscript; line art stays sharp at any print size.
    fig.savefig(path.with_suffix(".pdf"))
    plt.close(fig)
    return path


def figure_outlier_alert(payload: dict, out: Path) -> Path:
    """Fig. 6 -- what a downstream outlier consumer inherits from the policy.

    (a) Detection quality at frame granularity, split by signal quality, so the
        gap between the clean head and the degraded tail is visible rather than
        averaged away.
    (b) Age of the triggering sample at the view-state update, per run.
        Detection work is a flat ~1.7 ms and is timed separately.
    """
    det = payload["detection"]
    runs = payload["replay"]
    fig, axes = plt.subplots(1, 2, figsize=(7.0, 3.0),
                             gridspec_kw={"width_ratios": [1.0, 1.15]},
                             layout="constrained")

    # (a) precision / recall / F1 for the two segments.
    # Each metric has its own solid colour in each segment. Alpha on one hue
    # made the three legend swatches look alike, and the warm bars had no key.
    ax = axes[0]
    metric_names = ("precision", "recall", "F1")
    groups = [
        ("clean head\n(first 25 min)", det["clean_head"], "clean",
         ("#1a5276", "#2e86c1", "#85c1e9")),
        ("degraded tail\n(last 5 min)", det["degraded_tail"], "tail",
         ("#d35400", "#f1c40f", "#f9e79f")),
    ]
    width = 0.26
    for gi, (_label, block, _tag, colours) in enumerate(groups):
        for mi, metric in enumerate(("precision", "recall", "f1")):
            x = gi + (mi - 1) * width
            ax.bar(x, block[metric], width=width * 0.92, color=colours[mi],
                   edgecolor="white", linewidth=0.6)
            ax.annotate(f"{block[metric]:.2f}", (x, block[metric]),
                        textcoords="offset points", xytext=(0, 1.5),
                        ha="center", fontsize=5.8)
    ax.set_xticks(range(len(groups)))
    ax.set_xticklabels([g[0] for g in groups], fontsize=6.5)
    ax.set_ylim(0, 1.18)
    ax.set_ylabel("frame-level score")
    ax.set_title(f"(a) fixed rule, no tuning (AP = {det['whole_record']['pr_auc']:.2f})")
    from matplotlib.patches import Patch
    handles = []
    for _label, _block, tag, colours in groups:
        for name, colour in zip(metric_names, colours):
            handles.append(Patch(
                facecolor=colour, edgecolor="#666666", linewidth=0.4,
                label=f"{name}, {tag}"))
    ax.legend(handles=handles, loc="upper right", ncol=2, frameon=False,
              fontsize=5.6, borderpad=0.2, labelspacing=0.25,
              handlelength=1.1, columnspacing=0.8)

    # (b) sample age at the view-state update: one marker per run.
    ax = axes[1]
    policies = [p for p in ("drop_oldest", "block")
                if any(r["policy"] == p for r in runs)]
    for i, policy in enumerate(policies):
        st = STYLE[policy]
        cells = [r for r in runs if r["policy"] == policy]
        p50s = [c["alert_delay_ms"]["p50"] for c in cells]
        p95s = [c["alert_delay_ms"]["p95"] for c in cells]
        for j, v in enumerate(p50s):
            ax.plot(i - 0.13 + 0.02 * j, v, marker="o", ms=3.2, color=st["color"],
                    alpha=0.55, ls="none")
        for j, v in enumerate(p95s):
            ax.plot(i + 0.13 + 0.02 * j, v, marker="s", ms=3.2, color=st["color"],
                    alpha=0.55, ls="none")
        median_p50 = sorted(p50s)[len(p50s) // 2]
        ax.plot([i - 0.28, i - 0.02], [median_p50, median_p50],
                color=st["color"], lw=2.0, solid_capstyle="butt")
    costs = [r["detector_cost_ms"]["p50"] for r in runs]
    cost_med = sorted(costs)[len(costs) // 2]
    ax.axhline(cost_med, color="#2e7d32", lw=0.9, ls=":")
    ax.annotate(f"detection itself: {cost_med:.1f} ms", xy=(0.02, cost_med),
                xycoords=("axes fraction", "data"), xytext=(2, 3),
                textcoords="offset points", fontsize=6.2, color="#2e7d32")
    ax.set_yscale("log")
    ax.set_xticks(range(len(policies)))
    ax.set_xticklabels([LABEL[p] for p in policies])
    ax.set_xlim(-0.5, len(policies) - 0.5)
    ax.set_ylim(cost_med * 0.45, None)
    ax.set_ylabel("sample age at view-state update (ms)")
    ax.set_title("(b) that age follows the admission policy")
    ax.plot([], [], "o", color="#444444", ms=3.2, ls="none", label="p50")
    ax.plot([], [], "s", color="#444444", ms=3.2, ls="none", label="p95")
    ax.legend(loc="upper left", frameon=False, fontsize=6.2)

    path = out / "fig6_outlier_alert.png"
    fig.savefig(path)
    plt.close(fig)
    return path


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--ablation", default="measurements/policy_ablation.json")
    ap.add_argument("--scenario", default="measurements/extreme_scenario.json")
    ap.add_argument("--anomaly", default="measurements/anomaly_detection.json")
    ap.add_argument("--output", default="paper/softx/figures")
    args = ap.parse_args()

    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=True)

    ablation = _load(Path(args.ablation))
    made = [figure_architecture(out),
            figure_staleness(ablation, out),
            figure_cost_of_keeping(ablation, out)]

    scenario_path = Path(args.scenario)
    if scenario_path.exists():
        made.append(figure_scenario(_load(scenario_path), out))
    else:
        print(f"skip Fig. 5: {scenario_path} not found")

    shots = [
        (Path("output/figures/gui_policy_drop_oldest.png"),
         "(a) drop-oldest: staleness p95 143.8 ms, 2111 FIFO drops"),
        (Path("output/figures/gui_policy_block.png"),
         "(b) block: staleness p95 5748.9 ms, 0 FIFO drops"),
    ]
    if all(p.exists() for p, _ in shots):
        made.append(figure_gui_pair(shots, out))
    else:
        print("skip Fig. 4 plate: source screenshots are produced by "
              "tools/capture_gui.py (the composed plate is already committed)")

    anomaly_path = Path(args.anomaly)
    if anomaly_path.exists():
        anomaly = _load(anomaly_path)
        if "detection" in anomaly and anomaly.get("replay"):
            made.append(figure_outlier_alert(anomaly, out))
        else:
            print("skip Fig. 6: run `python examples/run_anomaly_eval.py` first")
    else:
        print(f"skip Fig. 6: {anomaly_path} not found")

    for path in made:
        print(f"wrote {path} ({path.stat().st_size / 1024:.0f} KiB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
