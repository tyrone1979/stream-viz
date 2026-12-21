"""Report generation from run records.

Two outputs: a Markdown report (tables, verdicts, figures) and the figures
themselves.  Everything is derived from the JSON records, so a report can be
rebuilt after the fact and a reviewer can re-derive any number in it.
"""

from __future__ import annotations

import datetime as _dt
import os
from collections import Counter, defaultdict

from .runner import load_records

POLICY_ORDER = ["drop_oldest", "drop_newest", "block", "unbounded"]
POLICY_LABEL = {"drop_oldest": "drop-oldest", "drop_newest": "drop-newest",
                "block": "block", "unbounded": "capped-growth"}


def _name(record: dict) -> str:
    spec = record["spec"]
    return spec.get("label") or spec["sut"]


def _ok(records: list[dict]) -> list[dict]:
    return [r for r in records if r.get("status") == "ok"]


def _fmt(value, digits: int = 1) -> str:
    if value is None:
        return "—"
    if isinstance(value, float):
        if value == float("inf"):
            return "never"
        return f"{value:.{digits}f}"
    return str(value)


def _group(records: list[dict]) -> dict:
    out = defaultdict(list)
    for r in records:
        out[_name(r)].append(r)
    return out


def _table(headers: list[str], rows: list[list[str]]) -> str:
    lines = ["| " + " | ".join(headers) + " |",
             "| " + " | ".join("---" for _ in headers) + " |"]
    for row in rows:
        lines.append("| " + " | ".join(row) + " |")
    return "\n".join(lines)


def _versions(records: list[dict]) -> list[str]:
    seen = {}
    for r in records:
        env = r.get("env", {})
        key = (env.get("host"), env.get("platform"), env.get("python"))
        seen[key] = seen.get(key, 0) + 1
    return [f"`{h}` · {p} · Python {py} ({n} runs)" for (h, p, py), n in seen.items()]


def _fired(record: dict) -> list[str]:
    return [c["name"] for c in record["checks"] if not c["passed"] and not c["advisory"]]


def build_report(run_dirs, out_dir: str, title: str = "StreamViz probe report") -> str:
    if isinstance(run_dirs, str):
        run_dirs = [run_dirs]
    os.makedirs(out_dir, exist_ok=True)
    fig_dir = os.path.join(out_dir, "figures")
    os.makedirs(fig_dir, exist_ok=True)

    sections = []
    all_records = []
    for d in run_dirs:
        recs = _ok(load_records(d))
        all_records.extend(recs)
        sections.append((os.path.basename(os.path.normpath(d)), recs))

    figures = _figures(all_records, fig_dir)
    md = [f"# {title}", ""]
    md.append(f"Generated {_dt.datetime.now().strftime('%Y-%m-%d %H:%M')} from "
              f"{len(all_records)} runs in {len(run_dirs)} campaign director"
              f"{'y' if len(run_dirs) == 1 else 'ies'}.")
    md.append("")
    md += ["## Environment", ""]
    md += [f"- {v}" for v in _versions(all_records)]
    names = sorted({_name(r) for r in all_records})
    md += ["", f"Systems under test: {', '.join(f'`{n}`' for n in names)}", ""]

    for name, recs in sections:
        if not recs:
            continue
        md += _section(name, recs)

    mut = [r for r in all_records if r["spec"].get("mutant")]
    if mut:
        md += _detection(mut, [r for r in all_records if not r["spec"].get("mutant")])

    if figures:
        md += ["## Figures", ""]
        for label, path in figures.items():
            rel = os.path.relpath(path, out_dir).replace(os.sep, "/")
            md.append(f"**{label}**")
            md.append("")
            md.append(f"![{label}]({rel})")
            md.append("")

    md += _repro(all_records)
    path = os.path.join(out_dir, "report.md")
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(md))
    return path


def _section(name: str, recs: list[dict]) -> list[str]:
    md = [f"## {name}", ""]
    by_sut = _group(recs)
    verdicts = Counter(r["verdict"] for r in recs)
    md.append(f"{len(recs)} runs · " + " · ".join(f"{k} {v}" for k, v in sorted(verdicts.items())))
    md.append("")

    # 1. per system headline
    rows = []
    for sut in sorted(by_sut):
        rs = by_sut[sut]
        v = Counter(r["verdict"] for r in rs)
        p95 = max((r["metrics"]["p95_staleness_ms"] for r in rs), default=0.0)
        loss = max((r["metrics"]["loss_rate"] for r in rs), default=0.0)
        sysloss = max((r["metrics"]["system_loss"] for r in rs), default=0)
        fired = Counter(n for r in rs for n in _fired(r))
        rows.append([f"`{sut}`", str(len(rs)),
                     " / ".join(f"{k} {n}" for k, n in sorted(v.items())),
                     _fmt(p95), f"{loss * 100:.1f}%", str(sysloss),
                     ", ".join(f"{n}×{c}" for n, c in sorted(fired.items())) or "—"])
    md.append(_table(["system", "runs", "verdict", "worst p95 staleness (ms)", "worst loss",
                      "unexplained frames", "checks that fired"], rows))
    md.append("")

    # 2. policy comparison: worst case per policy per system
    rows = []
    suts = sorted(by_sut)
    for policy in POLICY_ORDER:
        row = [POLICY_LABEL[policy]]
        for sut in suts:
            rs = [r for r in by_sut[sut] if r["spec"]["sink"]["policy"] == policy]
            if not rs:
                row.append("—")
                continue
            p95 = max(r["metrics"]["p95_staleness_ms"] for r in rs)
            lr = max(r["metrics"]["loss_rate"] for r in rs)
            row.append(f"{_fmt(p95)} ms / {lr * 100:.1f}%")
        rows.append(row)
    md.append("**Worst case per admission policy** (p95 staleness / loss rate over every run in this section)")
    md.append("")
    md.append(_table(["policy"] + [f"`{s}`" for s in suts], rows))
    md.append("")

    # 3. loss split at the heaviest offered rate
    rows = []
    for sut in suts:
        rs = by_sut[sut]
        heaviest = max(r["spec"]["load"]["rate"] for r in rs)
        top = [r for r in rs if r["spec"]["load"]["rate"] == heaviest]
        sink = max(r["metrics"]["sink_loss"] for r in top)
        sysl = max(r["metrics"]["system_loss"] for r in top)
        prod = max(1, max(r["metrics"]["produced"] for r in top))
        rows.append([f"`{sut}`", f"{heaviest:g}", f"{100.0 * sink / prod:.1f}%",
                     f"{100.0 * sysl / prod:.1f}%"])
    md.append("**Where the frames went at the heaviest offered rate**")
    md.append("")
    md.append(_table(["system", "offered rate (samples/s)", "discarded by the sink",
                      "never delivered by the system"], rows))
    md.append("")

    # 4. check pass rate
    check_names = [c["name"] for c in recs[0]["checks"]]
    rows = []
    for sut in suts:
        rs = by_sut[sut]
        row = [f"`{sut}`"]
        for nm in check_names:
            hits = [c for r in rs for c in r["checks"] if c["name"] == nm]
            dec = [c for c in hits if not c["advisory"]]
            pool = dec or hits
            passed = sum(1 for c in pool if c["passed"])
            row.append(f"{passed}/{len(pool)}" if pool else "—")
        rows.append(row)
    md.append("**How often each check passed** (deciding occurrences only)")
    md.append("")
    md.append(_table(["system"] + check_names, rows))
    md.append("")

    # 5. failures
    fails = [r for r in recs if r["verdict"] == "FAIL"]
    if fails:
        rows = []
        for r in fails[:40]:
            rows.append([f"`{_name(r)}`", r["spec"]["sink"]["policy"],
                         f"c{r['spec']['sink']['capacity']}",
                         _fmt(r["spec"]["load"]["rate"], 0),
                         f"{r['metrics']['p95_staleness_ms']:.1f}",
                         f"{r['metrics']['loss_rate'] * 100:.1f}%",
                         ", ".join(_fired(r))])
        planted = sum(1 for r in fails if r["spec"].get("mutant"))
        md.append(f"**Failing runs** (showing {len(rows)} of {len(fails)}, failures per system in the "
                  f"first table)")
        if planted:
            md.append("")
            md.append(f"{planted} of these {len(fails)} are planted faults from the mutation campaign: "
                      "the run is meant to fail, and the loss shown for them is the bursty "
                      "baseline load, not the fault.")
        md.append("")
        md.append(_table(["system", "policy", "cap", "rate", "p95 (ms)", "loss",
                          "checks that fired"], rows))
        md.append("")
    return md


def _detection(mutants: list[dict], healthy: list[dict]) -> list[str]:
    md = ["## Planted faults", ""]
    md.append("A mutant breaks exactly one property on top of a real adapter, so a check that "
              "fires can only be explained by the planted fault. *Detected* counts runs with at "
              "least one failing deciding check.")
    md.append("")
    rows = []
    for key in sorted({_name(r) for r in mutants}):
        rs = [r for r in mutants if _name(r) == key]
        det = sum(1 for r in rs if _fired(r))
        fired = Counter(n for r in rs for n in _fired(r))
        rows.append([f"`{key}`", str(len(rs)), f"{det}/{len(rs)}",
                     ", ".join(f"{n}×{c}" for n, c in sorted(fired.items())) or "—"])
    md.append(_table(["fault", "runs", "detected", "checks that fired"], rows))
    md.append("")

    if healthy:
        false_alarms = [r for r in healthy if _fired(r)]
        rate = 100.0 * len(false_alarms) / len(healthy)
        md.append(f"**Specificity.** {len(healthy) - len(false_alarms)} of {len(healthy)} unmutated "
                  f"runs stayed green ({rate:.1f}% false-alarm rate).")
        if false_alarms:
            examples = Counter(n for r in false_alarms for n in _fired(r))
            md.append("")
            md.append("Checks that fired on an unmutated run: "
                      + ", ".join(f"`{n}` ×{c}" for n, c in sorted(examples.items()))
                      + ". These are the configurations where the contract, not the system, is "
                        "what failed.")
        md.append("")
    return md


def _repro(records: list[dict]) -> list[str]:
    md = ["## Reproducing", ""]
    md.append("Every number above comes from one JSON record per run. To rebuild the report from "
              "records already on disk:")
    md.append("")
    md.append("```bash")
    md.append("svprobe report --runs runs/contract runs/overload runs/mutation --out report/")
    md.append("```")
    md.append("")
    md.append("To re-run one cell of the matrix:")
    md.append("")
    sample = next((r for r in records if r["spec"]["sut"] != "loopback"), records[0])
    s = sample["spec"]
    opts = "".join(f" --option {k}={v}".lower() for k, v in (s.get("options") or {}).items())
    md.append("```bash")
    md.append(f"svprobe run --sut {s['sut']} --address <host:port> "
              f"--rate {s['load']['rate']:g} --duration {s['load']['duration_s']:g} "
              f"--capacity {s['sink']['capacity']} --policy {s['sink']['policy']}{opts}")
    md.append("```")
    md.append("")
    return md


def _figures(records: list[dict], fig_dir: str) -> dict:
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except Exception:
        return {}
    figs = {}
    by_sut = _group(records)
    suts = sorted(by_sut)

    # 1. staleness against offered rate, one panel per system, one line per policy
    # Mutants and the healthy baselines are single runs of one configuration: they
    # belong in the detection figure, not in a sweep.
    plot_suts = [s for s in suts
                 if s != "loopback" and not s.endswith("-healthy")
                 and not any(r["spec"].get("mutant") for r in by_sut[s])][:12]
    if plot_suts:
        ncol = 3
        nrow = (len(plot_suts) + ncol - 1) // ncol
        fig, axes = plt.subplots(nrow, ncol, figsize=(3.6 * ncol, 2.9 * nrow), squeeze=False)
        flat = [ax for row in axes for ax in row]
        for ax, sut in zip(flat, plot_suts):
            for policy in POLICY_ORDER:
                pts = defaultdict(list)
                for r in by_sut[sut]:
                    if r["spec"]["sink"]["policy"] != policy:
                        continue
                    if r["spec"]["load"]["burst_factor"] > 1.5:
                        continue
                    pts[r["spec"]["load"]["rate"]].append(r["metrics"]["p95_staleness_ms"])
                if not pts:
                    continue
                xs = sorted(pts)
                ys = [sum(pts[x]) / len(pts[x]) for x in xs]
                ax.plot(xs, ys, marker="o", ms=3, lw=1.2, label=POLICY_LABEL[policy])
            ax.set_title(sut, fontsize=9)
            ax.set_xlabel("offered rate (samples/s)", fontsize=8)
            ax.set_ylabel("p95 staleness (ms)", fontsize=8)
            ax.set_yscale("log")
            ax.tick_params(labelsize=7)
            ax.grid(alpha=0.3, lw=0.5)
            ax.legend(fontsize=6)
        for ax in flat[len(plot_suts):]:
            ax.set_visible(False)
        fig.tight_layout()
        path = os.path.join(fig_dir, "staleness_vs_rate.png")
        fig.savefig(path, dpi=160)
        plt.close(fig)
        figs["p95 staleness against offered rate, per admission policy"] = path

    # 2. loss split at the heaviest load
    plot_suts = [s for s in suts if s != "loopback" and not s.endswith("-healthy")
                 and not any(r["spec"].get("mutant") for r in by_sut[s])]
    if plot_suts:
        fig, ax = plt.subplots(figsize=(8.4, 3.8))
        labels, sink_l, sys_l = [], [], []
        for sut in plot_suts:
            heaviest = max(r["spec"]["load"]["rate"] for r in by_sut[sut])
            rs = [r for r in by_sut[sut] if r["spec"]["load"]["rate"] == heaviest
                  and r.get("settle", {}).get("quiet", True)
                  and r.get("settle", {}).get("drained", True)]
            if not rs:
                continue
            # The worst run whose accounting closed: a run that ran out of settle
            # budget has frames of unknown fate and does not belong in a split.
            worst = max(rs, key=lambda r: r["metrics"]["loss_rate"])
            prod = max(1, worst["metrics"]["produced"])
            sink_l.append(100.0 * worst["metrics"]["sink_loss"] / prod)
            sys_l.append(100.0 * worst["metrics"]["system_loss"] / prod)
            # What was offered, not what was asked for: a publisher that cannot
            # reach the nominal rate would otherwise be read as a system that
            # survived it. The rate goes on its own line, and the labels are
            # rotated, so neighbouring names do not run into each other.
            achieved = worst["load"]["achieved_rate"]
            if abs(achieved - heaviest) > 0.05 * heaviest:
                labels.append(f"{sut}\n{achieved:.0f}/s")
            else:
                labels.append(sut)
        x = list(range(len(labels)))
        ax.bar(x, sink_l, width=0.62, label="discarded by the sink", color="#4c72b0")
        ax.bar(x, sys_l, width=0.62, bottom=sink_l, label="never delivered by the system",
               color="#c44e52")
        ax.set_xticks(x)
        ax.set_xticklabels(labels, fontsize=8, rotation=35, ha="right")
        ax.set_ylabel("share of produced frames (%)", fontsize=8)
        ax.set_ylim(0, 118)
        ax.tick_params(labelsize=8)
        ax.legend(fontsize=7, ncol=2, loc="upper center", frameon=False)
        ax.grid(alpha=0.3, axis="y", lw=0.5)
        fig.tight_layout()
        path = os.path.join(fig_dir, "loss_split.png")
        fig.savefig(path, dpi=160)
        plt.close(fig)
        figs["where the frames went, heaviest offered rate per system"] = path

    # 3. which check fires on which planted fault
    mutants = sorted({_name(r) for r in records if r["spec"].get("mutant")})
    if mutants:
        fired: dict[str, Counter] = defaultdict(Counter)
        total: Counter = Counter()
        for r in records:
            if not r["spec"].get("mutant"):
                continue
            key = _name(r)
            total[key] += 1
            for nm in _fired(r):
                fired[key][nm] += 1
        names = sorted({n for f in fired.values() for n in f})
        fig, ax = plt.subplots(figsize=(6.2, 0.42 * len(mutants) + 1.8))
        for i, key in enumerate(mutants):
            for j, nm in enumerate(names):
                v = fired[key].get(nm, 0) / max(1, total[key])
                ax.scatter(j, i, s=40 + 240 * v, color="#c44e52" if v > 0 else "#dddddd")
        ax.set_xticks(range(len(names)))
        ax.set_xticklabels(names, rotation=30, ha="right", fontsize=7)
        ax.set_yticks(range(len(mutants)))
        ax.set_yticklabels(mutants, fontsize=7)
        ax.set_title("which check fires on which planted fault (area = share of runs)", fontsize=9)
        ax.grid(alpha=0.25, lw=0.5)
        fig.tight_layout()
        path = os.path.join(fig_dir, "detection.png")
        fig.savefig(path, dpi=160)
        plt.close(fig)
        figs["planted faults and the checks that caught them"] = path
    return figs
