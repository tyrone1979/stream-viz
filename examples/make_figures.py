"""Regenerate the figures of the IST manuscript (``paper/ist``).

Every plotted number comes from an archived measurement under
``measurements/ist/``:

    E1_rate_capacity/summary.csv            (capacity figure, ratio panels)
    E1B_fixed_rate/raw/                     (ratio panels, panel c)
    budget_rerun/policy_ablation.json       (budget panels)
    burst_rerun/extreme_scenario.json       (burst figure)

Run from the root of the repository after any re-measurement:

    python examples/make_figures.py

The architecture figure is drawn from code. The dashboard plate is the one
figure that is not derived from these files: it is composed from two
screenshots of a live run, which ``tools/capture_gui.py`` takes and which are
archived under ``measurements/ist/gui_capture/``.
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
    xs, labels, plotted = [], [], []
    for i, policy in enumerate(POLICIES):
        cell = cells.get(policy)
        if cell is None:
            continue
        p50 = _med(cell["latency.staleness_p50_ms"])
        p95 = _med(cell["latency.staleness_p95_ms"])
        mx = _med(cell["latency.staleness_max_ms"])
        st = STYLE[policy]
        # One marker shape per statistic for every policy, as the caption
        # states. The policy is given by the position on the axis and the
        # colour, not by the marker.
        ax.plot([i, i], [p50, mx], color=st["color"], lw=1.0)
        ax.plot(i, p50, marker="o", ms=4, color=st["color"])
        ax.plot(i, p95, marker="s", ms=5, color=st["color"])
        ax.plot(i, mx, marker="_", ms=7, mew=1.2, color=st["color"])
        xs.append(i)
        labels.append(st["label"])
        plotted.append(policy)
    ax.set_yscale("log")
    ax.set_xticks(xs)
    ax.set_xticklabels(labels, rotation=28, ha="right")
    # The coloured axis labels are the colour key.
    for tick, policy in zip(ax.get_xticklabels(), plotted):
        tick.set_color(STYLE[policy]["color"])
    ax.set_ylabel("post-fold staleness (ms)")
    ax.set_title("6 sensors, 3x burst, periodic outage", fontsize=8.5)
    # Legend by shape: the marker shape is the statistic, the colour is the
    # policy and is keyed by the axis labels.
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
    """The two dashboard screenshots as one side-by-side plate."""
    from PIL import Image, ImageDraw, ImageFont

    images = [(Image.open(p).convert("RGB"), tag) for p, tag in shots if p.exists()]
    if not images:
        raise FileNotFoundError("no GUI screenshots to compose")
    scale = 0.6
    resized = [(im.resize((int(im.width * scale), int(im.height * scale)),
                          Image.LANCZOS), tag) for im, tag in images]
    pad, gap, strip = 8, 12, 30
    width = sum(im.width for im, _ in resized) + gap * (len(resized) - 1) + 2 * pad
    height = max(im.height for im, _ in resized) + strip + 2 * pad
    plate = Image.new("RGB", (width, height), "white")
    draw = ImageDraw.Draw(plate)
    try:
        font = ImageFont.truetype(
            str(Path(matplotlib.get_data_path()) / "fonts" / "ttf" / "DejaVuSans.ttf"),
            20)
    except OSError:
        font = ImageFont.load_default()
    x = pad
    for im, tag in resized:
        plate.paste(im, (x, pad + strip))
        draw.text((x + 4, pad + 2), tag, fill="#222222", font=font)
        x += im.width + gap
    path = out / "fig4_gui_policy_pair.png"
    plate.save(path, optimize=True)
    return path


def figure_architecture(out: Path) -> Path:
    """Fig. 1 -- the pipeline path, drawn in the plain box-and-arrow style.

    The figure shows only what Section 4.1 states: producer, loopback UDP,
    the two FIFOs, the parser, one consumer, and the staleness stamp written
    when the fold finishes. Buffer capacities and per-experiment settings are
    left to the text.
    """
    from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

    mono = {"family": "monospace"}
    fig, ax = plt.subplots(figsize=(10.8, 5.05))
    fig.subplots_adjust(left=0, right=1, top=1, bottom=0)
    ax.set_xlim(0, 1080)
    ax.set_ylim(505, 0)
    ax.axis("off")

    def box(x, y, w, h, title, sub, colour, edge):
        ax.add_patch(FancyBboxPatch(
            (x, y), w, h, boxstyle="round,pad=0,rounding_size=12",
            facecolor=colour, edgecolor=edge, linewidth=1.2, zorder=2))
        ax.text(x + w / 2, y + h * 0.38, title, ha="center", va="center",
                fontsize=10.5, zorder=3, **mono)
        if sub:
            ax.text(x + w / 2, y + h * 0.79, sub, ha="center", va="center",
                    fontsize=7.6, color="#4a5568", zorder=3, **mono)

    def arrow(p0, p1, colour="#4a5568"):
        ax.add_patch(FancyArrowPatch(
            p0, p1, arrowstyle="-|>", mutation_scale=12, linewidth=1.2,
            color=colour, zorder=1, shrinkA=0, shrinkB=0))

    top, height = 77.0, 108.0
    box(20, top, 137, height, "producer", "independent process",
        "#f4f6f8", "#4a5568")
    box(262, top, 168, height, "source FIFO", "incoming datagrams",
        "#fdf1e7", "#c1440e")
    box(494, top, 145, height, "parser", "validates datagrams",
        "#f4f6f8", "#4a5568")
    box(692, top, 169, height, "frame FIFO", "spectrum and waveform",
        "#fdf1e7", "#c1440e")

    arrow((157, 131), (261, 131))
    ax.text(209, 113, "UDP", ha="center", va="center", fontsize=7.6,
            color="#4a5568", **mono)
    ax.text(209, 152, "loopback", ha="center", va="center", fontsize=7.6,
            color="#4a5568", **mono)
    arrow((430, 131), (493, 131))
    arrow((639, 131), (691, 131))

    # Conservation chain: one dashed line with the four counting points.
    ax.text(27, 210, "conservation chain: a run whose chain does not close "
            "is reported broken", ha="left", va="center", fontsize=7.6,
            color="#4a5568", **mono)
    ax.plot([30, 852], [230, 230], color="#8a94a3", lw=0.9,
            linestyle=(0, (3, 3)), zorder=1)
    for x, label in ((94, "sent"), (337, "received"), (566, "parsed"),
                     (776, "displayed")):
        ax.plot([x, x], [224, 236], color="#8a94a3", lw=0.9, zorder=1)
        ax.text(x, 250, label, ha="center", va="center", fontsize=7.6,
                color="#4a5568", **mono)

    # One consumer drains the frame FIFO; a later reader sees the same batch.
    arrow((772, 186), (703, 308))
    box(577, 311, 243, 120, "consumer", "one drain of the FIFO",
        "#eaf2f8", "#1b6ca8")
    arrow((820, 371), (849, 371))
    box(850, 311, 200, 120, "detector", "same batch, after stamp",
        "#eef5ee", "#2e7d32")
    ax.text(698, 457, "staleness stamped when the fold finishes",
            ha="center", va="center", fontsize=8.0, color="#1b6ca8", **mono)

    ax.text(540, 42, "StreamViz: the path from producer to display",
            ha="center", va="center", fontsize=11.5, **mono)

    path = out / "fig1_architecture.png"
    fig.savefig(path, dpi=200)
    fig.savefig(path.with_suffix(".pdf"))
    plt.close(fig)
    return path


def figure_ratio_panels(root: Path, out: Path) -> Path:
    """Four panels of post-fold staleness p95 for the E1 family of batches.

    (a) record 100 against the offered-load ratio at capacity 8 (E1),
    (b) GW150914 against the ratio at capacity 8 (the E1 subset),
    (c) record 100 against capacity at a fixed 11.776 Mbit/s (E1-B),
    (d) frame-FIFO discards against staleness for every E1 cell on record 100.

    Sources: ``measurements/ist/E1_rate_capacity/summary.csv`` (cell medians
    and ranges) and the raw JSON of ``measurements/ist/E1B_fixed_rate/raw``.
    The vertical axis is logarithmic, because the drop policies sit at a few
    milliseconds and block reaches several hundred.
    """
    import csv
    import statistics

    import numpy as np

    order = ["drop_oldest", "drop_newest", "block", "unbounded"]
    summary_path = root / "measurements" / "ist" / "E1_rate_capacity" / "summary.csv"
    with summary_path.open(encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))

    def series(dataset, metric):
        for policy in order:
            cells = [r for r in rows if r["dataset"] == dataset and r["policy"] == policy]
            cells.sort(key=lambda r: float(r["offered_load_ratio"]))
            yield policy, cells, metric

    # E1-B: medians of the three executions in each cell.
    raw_dir = root / "measurements" / "ist" / "E1B_fixed_rate" / "raw"
    fixed = {p: {} for p in order}
    for path in raw_dir.glob("*.json"):
        record = json.loads(path.read_text(encoding="utf-8"))
        policy, capacity = record["policy"], int(record["frame_capacity"])
        fixed[policy].setdefault(capacity, []).append(record)
    fixed_x, fixed_lo, fixed_hi = [], None, None
    for policy in order:
        capacities = sorted(fixed[policy])
        if not fixed_x:
            fixed_x = capacities
            fixed_lo = [min(r["latency"]["staleness_p95_ms"] for r in fixed[policy][c]) for c in capacities]
            fixed_hi = [max(r["latency"]["staleness_p95_ms"] for r in fixed[policy][c]) for c in capacities]
        assert capacities == fixed_x, (policy, capacities)
    fixed_med = {
        p: [statistics.median(r["latency"]["staleness_p95_ms"] for r in fixed[p][c]) for c in fixed_x]
        for p in order
    }
    # cross-check against the values printed in the paper (Table 8 of the
    # previous layout): staleness / frame-FIFO discards at 8, 16, 32 packets.
    expected = {
        "drop_oldest": [4.0, 5.0, 5.0], "drop_newest": [14.35, 5.0, 5.0],
        "block": [903.5, 20.0, 5.0], "unbounded": [5.0, 5.0, 5.0],
    }
    for policy, values in expected.items():
        assert fixed_med[policy] == values, (policy, fixed_med[policy])

    fig, axes = plt.subplots(2, 2, figsize=(7.2, 5.0))
    for ax, dataset, letter, title in (
        (axes[0][0], "mitdb", "(a)", "Record 100, capacity 8"),
        (axes[0][1], "gwosc", "(b)", "GW150914, capacity 8"),
    ):
        for policy, cells, _ in series(dataset, "staleness_p95_median"):
            xs = [float(r["offered_load_ratio"]) for r in cells]
            ys = [float(r["staleness_p95_median"]) for r in cells]
            lo = [y - float(r["staleness_p95_min"]) for y, r in zip(ys, cells)]
            hi = [float(r["staleness_p95_max"]) - y for y, r in zip(ys, cells)]
            st = STYLE[policy]
            ax.errorbar(xs, ys, yerr=[lo, hi], color=st["color"], marker=st["marker"],
                        ls=st["ls"], ms=4, lw=1.0, capsize=2, elinewidth=0.8)
        ax.set_yscale("log")
        ax.set_xticks([0.5, 1.0, 1.5, 2.0, 2.5, 3.0])
        ax.set_xticklabels(["0.5", "1", "1.5", "2", "2.5", "3"])
        ax.set_xlabel("Offered-load ratio")
        ax.set_title(f"{letter} {title}")

    ax = axes[1][0]
    for policy, values in fixed_med.items():
        st = STYLE[policy]
        ax.plot(fixed_x, values, color=st["color"], marker=st["marker"], ls=st["ls"], ms=4, lw=1.0)
    ax.set_yscale("log")
    ax.set_xticks(fixed_x)
    ax.set_xticklabels([str(c) for c in fixed_x])
    def implied(value):
        values = np.asarray(value, dtype=float)
        out = np.full_like(values, np.nan)
        np.divide(16.0, values, out=out, where=values != 0)
        return out

    sec = ax.secondary_xaxis("top", functions=(implied, implied))
    sec.set_xticks([16 / c for c in fixed_x])
    sec.set_xticklabels([f"{16 / c:g}" for c in fixed_x])
    sec.set_xlabel("Implied ratio")
    sec.tick_params(labelsize=7)
    ax.set_xlabel("Frame-FIFO capacity (packets)")
    ax.set_title("(c) Record 100 at a fixed 11.776 Mbit/s")

    ax = axes[1][1]
    for policy, cells, _ in series("mitdb", "discard_median"):
        st = STYLE[policy]
        ax.scatter([float(r["discard_median"]) for r in cells],
                   [float(r["staleness_p95_median"]) for r in cells],
                   s=18, color=st["color"], marker=st["marker"])
    ax.set_yscale("log")
    ax.set_xlabel("Frame-FIFO discards (median)")
    ax.set_title("(d) Every E1 cell on record 100")

    for ax in (axes[0][0], axes[1][0]):
        ax.set_ylabel("Post-fold staleness p95 (ms)")
    axes[1][1].set_ylabel("Post-fold staleness p95 (ms)")

    handles = [plt.Line2D([], [], color=STYLE[p]["color"], marker=STYLE[p]["marker"],
                          ls=STYLE[p]["ls"], ms=4, lw=1.0, label=STYLE[p]["label"]) for p in order]
    fig.legend(handles=handles, loc="lower center", ncol=4, frameon=False,
               bbox_to_anchor=(0.5, 0.0))
    fig.tight_layout(rect=(0, 0.05, 1, 1))
    path = out / "fig_ratio_panels.png"
    fig.savefig(path, dpi=400)
    plt.close(fig)
    return path


def figure_budget_panels(payload: dict, out: Path) -> Path:
    """Four panels of the budget sweep (E1 with the tick varied, 8 Mbit/s, 8 packets).

    (a) post-fold staleness p95 against the injected budget, record 100,
    (b) the same on GW150914,
    (c) at 80 ms, p95 age of the discarded packets against post-fold staleness,
    (d) packets folded per frame against the budget, record 100.

    Source: ``measurements/ist/budget_rerun/policy_ablation.json``. Medians of
    three executions; error bars are their ranges. Panels (a), (b) and (c) use
    logarithmic axes.
    """
    delays = _delays(payload)
    longest = max(delays)
    fig, axes = plt.subplots(2, 2, figsize=(7.2, 5.0))

    for ax, dataset, letter, title in (
        (axes[0][0], "mitdb", "(a)", "Record 100"),
        (axes[0][1], "gwosc", "(b)", "GW150914"),
    ):
        for policy in POLICIES:
            xs, meds, lo, hi = [], [], [], []
            for d in delays:
                cell = _cell(payload, dataset, policy, d)
                if cell is None:
                    continue
                s = cell["latency.staleness_p95_ms"]
                xs.append(d)
                meds.append(s["median"])
                lo.append(s["median"] - s["min"])
                hi.append(s["max"] - s["median"])
            st = STYLE[policy]
            ax.errorbar(xs, meds, yerr=[lo, hi], color=st["color"], marker=st["marker"],
                        ls=st["ls"], ms=4, lw=1.0, capsize=2, elinewidth=0.8)
        ax.set_yscale("log")
        ax.set_xticks(delays)
        ax.set_xlabel("Injected budget (ms)")
        ax.set_title(f"{letter} {title}")

    # (c) discarded age against staleness at the longest tick. Colour is the
    # policy, the marker is the recording: a filled circle for record 100 and a
    # cross for GW150914. A policy that discards nothing has no discarded age
    # and is not plotted.
    # The two recordings fall on almost the same point, so the cross is drawn
    # last and larger than the filled marker it covers.
    ax = axes[1][0]
    for dataset, marker, ms, mew in (("mitdb", "o", 4.5, 1.0), ("gwosc", "x", 10, 1.5)):
        for policy in POLICIES:
            cell = _cell(payload, dataset, policy, longest)
            if cell is None:
                continue
            y = cell["discard.dropped_age_ms_p95"]["median"]
            if y <= 0:
                continue
            ax.plot(cell["latency.staleness_p95_ms"]["median"], y, marker=marker,
                    color=STYLE[policy]["color"], ms=ms, mew=mew, ls="none")
    lim = (3.0, 4000.0)
    ax.plot(lim, lim, color="#999999", lw=0.8, ls="--", zorder=0)
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlim(*lim)
    ax.set_ylim(1.5, 4000.0)
    ax.set_xlabel("Post-fold staleness p95 (ms)")
    ax.set_title(f"(c) At {longest:g} ms")
    ax.plot([], [], "o", color="#444444", ms=4.5, ls="none", label="record 100")
    ax.plot([], [], "x", color="#444444", ms=10, mew=1.5, ls="none", label="GW150914")
    ax.plot([], [], color="#999999", lw=0.8, ls="--", label="equal ages")
    ax.legend(loc="upper left", frameon=False, fontsize=6.5)

    ax = axes[1][1]
    for policy in POLICIES:
        xs, ys = [], []
        for d in delays:
            cell = _cell(payload, "mitdb", policy, d)
            if cell is None:
                continue
            xs.append(d)
            ys.append(cell["frame.packets_per_frame"])
        st = STYLE[policy]
        ax.plot(xs, ys, color=st["color"], marker=st["marker"], ls=st["ls"], ms=4, lw=1.0)
    ax.set_xticks(delays)
    ax.set_xlabel("Injected budget (ms)")
    ax.set_title("(d) Record 100")

    axes[0][0].set_ylabel("Post-fold staleness p95 (ms)")
    axes[0][1].set_ylabel("Post-fold staleness p95 (ms)")
    axes[1][0].set_ylabel("Age of discarded packets, p95 (ms)")
    axes[1][1].set_ylabel("Packets folded per frame")

    handles = [plt.Line2D([], [], color=STYLE[p]["color"], marker=STYLE[p]["marker"],
                          ls=STYLE[p]["ls"], ms=4, lw=1.0, label=STYLE[p]["label"]) for p in POLICIES]
    fig.legend(handles=handles, loc="lower center", ncol=4, frameon=False,
               bbox_to_anchor=(0.5, 0.0))
    fig.tight_layout(rect=(0, 0.05, 1, 1))
    path = out / "fig_budget_panels.png"
    fig.savefig(path, dpi=400)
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


def figure_capacity_ratio(root: Path, out: Path) -> Path:
    """Record 100 at ratio 1.5 against the frame-FIFO capacity (supplementary).

    (a) post-fold staleness p95 divided by the run length. E1 sends 3000
    datagrams, so at ratio 1.5 a run lasts 2.5 s at capacity 8 and halves with
    each doubling of the capacity; a pure run-length effect is a flat line.
    (b) frame-FIFO discards.

    Source: ``measurements/ist/E1_rate_capacity/summary.csv``. Each marker is
    the median of three executions.
    """
    import csv

    path = root / "measurements" / "ist" / "E1_rate_capacity" / "summary.csv"
    with path.open(encoding="utf-8") as handle:
        rows = [r for r in csv.DictReader(handle)
                if r["dataset"] == "mitdb" and abs(float(r["offered_load_ratio"]) - 1.5) < 1e-9]

    settings = {
        "font.size": 10, "axes.labelsize": 11, "axes.titlesize": 11,
        "xtick.labelsize": 10, "ytick.labelsize": 10, "legend.fontsize": 9,
        "axes.grid": False, "axes.spines.top": True, "axes.spines.right": True,
    }
    colour = {"drop_oldest": "#1a5276", "drop_newest": "#b9770e", "block": "#922b21",
              "unbounded": "#1e8449"}
    label = {"drop_oldest": "drop-oldest", "drop_newest": "drop-newest", "block": "block",
             "unbounded": "capped-growth (50×)"}
    with matplotlib.rc_context(settings):
        fig, axes = plt.subplots(1, 2, figsize=(7.2, 3.4))
        for policy in POLICIES:
            cells = sorted((r for r in rows if r["policy"] == policy),
                           key=lambda r: int(r["frame_capacity"]))
            capacities = [int(r["frame_capacity"]) for r in cells]
            run_length = [2.5 * 8 / c for c in capacities]
            rate = [float(r["staleness_p95_median"]) / length
                    for r, length in zip(cells, run_length)]
            discards = [float(r["discard_median"]) for r in cells]
            for ax, values in ((axes[0], rate), (axes[1], discards)):
                ax.plot(capacities, values, marker="o", color=colour[policy],
                        label=label[policy])
        for ax, letter, ylabel in (
            (axes[0], "(a)", "Staleness p95 / run length (ms/s)"),
            (axes[1], "(b)", "Frame-FIFO discards"),
        ):
            ax.set_xticks([8, 16, 32])
            ax.set_xlabel("FIFO capacity (packets)")
            ax.set_ylabel(ylabel)
            ax.set_title(letter)
        handles, labels = axes[0].get_legend_handles_labels()
        fig.legend(handles, labels, loc="lower center", ncol=4, frameon=False)
        fig.tight_layout(rect=(0, 0.08, 1, 1))
        path = out / "Fig_E1_capacity.png"
        fig.savefig(path, dpi=300)
        plt.close(fig)
    return path


def figure_fixed_duration(root: Path, out: Path) -> Path:
    """Distribution of post-fold staleness in the 30 s matrix (JSA manuscript).

    Three panels, one per frame-FIFO capacity. At each offered-load ratio and
    for each policy, the median (circle), the 95th percentile (square), and
    the maximum (dash) of one run, each as the median of three executions.
    A thin line joins the p95 values of one policy.

    Source: ``measurements/ist/E1C_fixed_duration/raw/``. The archived records
    store these three statistics of the per-fold series and not the series
    itself.
    """
    import statistics

    raw = root / "measurements" / "ist" / "E1C_fixed_duration" / "raw"
    runs: dict[tuple, list] = {}
    for path in sorted(raw.glob("*.json")):
        with path.open(encoding="utf-8") as handle:
            r = json.load(handle)
        key = (r["dataset"], r["kind"], float(r["offered_load_ratio"]),
               int(r["frame_capacity"]), r["policy"])
        runs.setdefault(key, []).append(r)

    ratios = [1.25, 1.5, 2.0]
    capacities = [8, 16, 32]
    offset = {"drop_oldest": -0.075, "drop_newest": -0.025,
              "unbounded": 0.025, "block": 0.075}
    stat_key = {"p50": "staleness_p50_ms", "p95": "staleness_p95_ms",
                "max": "staleness_max_ms"}

    def med(rs, key):
        return statistics.median(r["latency"][key] for r in rs)

    with matplotlib.rc_context({}):
        fig, axes = plt.subplots(1, 3, figsize=(7.0, 2.5), sharey=True)
        for ax, capacity, letter in zip(axes, capacities, ("(a)", "(b)", "(c)")):
            for policy in POLICIES:
                st = STYLE[policy]
                xs, p95s = [], []
                for ratio in ratios:
                    rs = runs[("mitdb", "matrix", ratio, capacity, policy)]
                    if len(rs) != 3:
                        raise SystemExit(f"expected three executions for {rs[0]['dataset']} "
                                         f"ratio {ratio} capacity {capacity} {policy}")
                    x = ratio + offset[policy]
                    p50, p95, mx = (med(rs, stat_key[k]) for k in ("p50", "p95", "max"))
                    ax.plot([x, x], [p50, mx], color=st["color"], lw=0.9, zorder=2)
                    ax.plot(x, p50, marker="o", ms=3.6, color=st["color"],
                            ls="none", zorder=3)
                    ax.plot(x, p95, marker="s", ms=4.6, color=st["color"],
                            ls="none", zorder=4)
                    ax.plot(x, mx, marker="_", ms=7, mew=1.2, color=st["color"],
                            ls="none", zorder=3)
                    xs.append(x)
                    p95s.append(p95)
                ax.plot(xs, p95s, color=st["color"], lw=0.7, alpha=0.45, zorder=1,
                        label=st["label"])
            ax.set_yscale("log")
            ax.set_xticks(ratios)
            ax.set_xlim(1.1, 2.15)
            ax.set_xlabel("Offered-load ratio")
            ax.set_title(f"{letter} capacity {capacity}", fontsize=8.5)
        axes[0].set_ylabel("Post-fold staleness (ms)")
        handles, labels = axes[0].get_legend_handles_labels()
        shapes = [("o", "median", 3.6), ("s", "p95", 4.6), ("_", "max", 7)]
        for marker, text, size in shapes:
            handles.append(plt.Line2D([], [], marker=marker, ls="none", color="#444444",
                                      ms=size, mew=1.2))
            labels.append(text)
        fig.legend(handles, labels, loc="lower center", ncol=7, frameon=False,
                   fontsize=6.4, columnspacing=1.0, handletextpad=0.4,
                   bbox_to_anchor=(0.5, -0.04))
        fig.tight_layout(rect=(0, 0.1, 1, 1))
        path = out / "fig_fixed_duration_dist.png"
        fig.savefig(path, dpi=300)
        plt.close(fig)
    return path


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--root", default=".", type=Path,
                    help="repository root that holds measurements/ and paper/")
    args = ap.parse_args()

    root = args.root.resolve()
    out = root / "paper" / "ist" / "figures"
    out.mkdir(parents=True, exist_ok=True)
    budget = root / "measurements" / "ist" / "budget_rerun" / "policy_ablation.json"
    burst = root / "measurements" / "ist" / "burst_rerun" / "extreme_scenario.json"

    made = [figure_architecture(out),
            figure_ratio_panels(root, out),
            figure_budget_panels(_load(budget), out),
            figure_capacity_ratio(root, out),
            figure_scenario(_load(burst), out)]

    shots = [(root / "measurements" / "ist" / "gui_capture" / "gui_policy_drop_oldest.png",
              "(a) drop-oldest"),
             (root / "measurements" / "ist" / "gui_capture" / "gui_policy_block.png",
              "(b) block")]
    if all(p.exists() for p, _ in shots):
        made.append(figure_gui_pair(shots, out))
    else:
        print("skip the dashboard plate: its two source screenshots are not under "
              "measurements/ist/gui_capture/; take them with tools/capture_gui.py")

    # The Journal of Systems Architecture manuscript adds one figure.
    jsa_out = root / "paper" / "jsa" / "figures"
    if jsa_out.is_dir():
        made.append(figure_fixed_duration(root, jsa_out))

    for path in made:
        print(f"wrote {path} ({path.stat().st_size / 1024:.0f} KiB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
