"""Write the supplementary tables and the per-run listings.

    python paper/probe/make_supplement.py
"""

from __future__ import annotations

import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, HERE)

from make_tables import load, name_of, sys_name, tex  # noqa: E402

RUNS = os.path.join(ROOT, "measurements", "runs")
OUT = os.path.join(HERE, "supplement")

SYNTHETIC = [
    "contract", "overload", "mutation",
    "extended", "extended-overload", "extended-mutation",
]
RECORDING = ["recording", "recording-skab", "recording-overload"]


def run_table(dirs, caption, label):
    rows = []
    for directory in dirs:
        path = os.path.join(RUNS, directory)
        if not os.path.isdir(path):
            continue
        for record in load([path]):
            spec = record["spec"]
            metrics = record["metrics"]
            rows.append(
                f"{tex(directory)} & {sys_name(name_of(record))} & "
                f"{tex(spec['sink']['policy'].replace('unbounded', 'capped'))} & "
                f"{spec['sink']['capacity']} & {spec['load']['rate']:.0f} & "
                f"{metrics['p95_staleness_ms']:.1f} & {100 * metrics['loss_rate']:.1f} & "
                f"{metrics['sink_loss']} & {metrics['system_loss']} & "
                f"{record['verdict']} \\\\"
            )
    body = "\n".join(rows) if rows else r"\multicolumn{10}{l}{No records yet.} \\"
    return "\n".join([
        r"\begingroup",
        r"\footnotesize",
        r"\setlength{\tabcolsep}{3pt}",
        r"\begin{longtable}{lllrrrrrrl}",
        rf"\caption{{{caption}}}\label{{{label}}}\\",
        r"\toprule",
        r"Campaign & System & Policy & Cap. & Rate & p95 ms & Loss \% & Sink & System & Verdict \\",
        r"\midrule",
        r"\endfirsthead",
        r"\toprule",
        r"Campaign & System & Policy & Cap. & Rate & p95 ms & Loss \% & Sink & System & Verdict \\",
        r"\midrule",
        r"\endhead",
        body,
        r"\bottomrule",
        r"\end{longtable}",
        r"\endgroup",
        "",
    ])


def main():
    os.makedirs(OUT, exist_ok=True)
    synthetic_dirs = [os.path.join(RUNS, name) for name in SYNTHETIC]
    # Summary tables are the same generator the paper used before the main text
    # moved to figures. They stay complete here.
    import make_tables
    records = make_tables.load(synthetic_dirs)
    tables = {
        "contract.tex": make_tables.table_contract(records),
        "policy.tex": make_tables.table_policy(records),
        "rates.tex": make_tables.table_rates(records),
        "holding.tex": make_tables.table_holding(records),
        "detection.tex": make_tables.table_detection(records),
        "runs-synthetic.tex": run_table(
            SYNTHETIC,
            "Every synthetic-payload run: p95 staleness, loss, and verdict.",
            "tab:runs-synthetic"),
    }
    recording_dirs = [os.path.join(RUNS, name) for name in RECORDING
                      if os.path.isdir(os.path.join(RUNS, name))]
    if os.path.isdir(os.path.join(RUNS, "recording")) and os.path.isdir(os.path.join(RUNS, "recording-skab")):
        overload = os.path.join(RUNS, "recording-overload")
        tables["recording.tex"] = make_tables.table_recording(
            [("MIT-BIH", os.path.join(RUNS, "recording")),
             ("SKAB", os.path.join(RUNS, "recording-skab"))],
            overload if os.path.isdir(overload) else None,
        )
        if recording_dirs:
            tables["runs-recording.tex"] = run_table(
                [name for name in RECORDING if os.path.isdir(os.path.join(RUNS, name))],
                "Every recording replay: p95 staleness, loss, and verdict.",
                "tab:runs-recording")
    for name, text in tables.items():
        # Supplementary tables are numbered by the supplement itself.
        text = text.replace(r"\begin{table}[t]", r"\begin{table}[H]")
        text = text.replace(r"\begin{table}[htbp]", r"\begin{table}[H]")
        with open(os.path.join(OUT, name), "w", encoding="utf-8") as f:
            f.write(text)
        print("wrote", name, "rows" if "runs-" in name else "")
    print("synthetic records", len(records))


if __name__ == "__main__":
    main()
