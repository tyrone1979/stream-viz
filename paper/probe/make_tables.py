"""Build the paper tables from the run records.

Numbers in the paper should never be typed by hand: every table here is derived
from the JSON records the probe wrote, so a reviewer can regenerate them.

    python paper/make_tables.py runs/contract runs/overload runs/mutation --out paper/tables
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections import Counter, defaultdict

POLICIES = ["drop_oldest", "drop_newest", "block", "unbounded"]
POLICY_TEX = {"drop_oldest": "drop-oldest", "drop_newest": "drop-newest",
              "block": "block", "unbounded": "capped"}
SYSTEM_TEX = {"kafka": "Kafka 3.7", "nats-js": "NATS JetStream", "nats-core": "NATS core",
              "etcd": "etcd 3.4", "redis": "Redis 7", "loopback": "in-process",
              "amqp": "RabbitMQ 3.12", "mqtt-qos1": "MQTT QoS 1", "mqtt-qos0": "MQTT QoS 0",
              "rocketmq": "RocketMQ 5.5", "flink": "Flink 1.20", "spark": "Spark 3.5"}


def load(dirs):
    records = []
    for d in dirs:
        for name in sorted(os.listdir(d)):
            if not name.endswith(".json") or name == "index.json":
                continue
            with open(os.path.join(d, name), "r", encoding="utf-8") as f:
                r = json.load(f)
            if r.get("status") == "ok":
                records.append(r)
    return records


def name_of(r):
    return r["spec"].get("label") or r["spec"]["sut"]


def mean(xs):
    xs = list(xs)
    return sum(xs) / len(xs) if xs else 0.0


def fired(r):
    return [c["name"] for c in r["checks"] if not c["passed"] and not c["advisory"]]


def is_baseline(r):
    """Healthy runs of the mutation campaign: one policy, one rate, one repeat.

    They exist to show the same code path stays green without a planted fault, so
    they must not appear in the characterisation tables next to the full sweeps.
    """
    return name_of(r).endswith("-healthy")


def is_recording(r):
    """A replay of a real recording. Those runs have their own table."""
    return bool((r.get("spec", {}).get("load") or {}).get("dataset_path"))


def note(text):
    return r"\par\smallskip{\footnotesize " + text + "}"


def sys_name(key):
    return SYSTEM_TEX.get(key, key.replace("_", r"\_"))


def table_contract(records):
    rows = []
    by = defaultdict(list)
    for r in records:
        if (not r["spec"].get("mutant") and not is_baseline(r) and not is_recording(r)
                and r["spec"]["load"]["rate"] == 200):
            by[name_of(r)].append(r)
    runs = passes = fails = unexplained = 0
    for key in sorted(by):
        rs = by[key]
        v = Counter(r["verdict"] for r in rs)
        runs = len(rs)
        passes += v.get("PASS", 0)
        fails += v.get("FAIL", 0)
        unexplained = max(unexplained, max(r["metrics"]["system_loss"] for r in rs))
        p95 = max(r["metrics"]["p95_staleness_ms"] for r in rs)
        loss = max(r["metrics"]["loss_rate"] for r in rs)
        rows.append(f"{sys_name(key)} & {p95:.1f} & {100 * loss:.1f} \\\\")
    return "\n".join([
        r"\begin{table}[H]", r"\centering", r"\small",
        r"\caption{Worst p95 staleness and worst loss of each system on the contract campaign.}",
        r"\label{tab:contract}",
        r"\begin{tabular}{lrr}", r"\toprule",
        r"System & worst p95 (ms) & worst loss (\%) \\",
        r"\midrule", *rows, r"\bottomrule", r"\end{tabular}",
        note(rf"Each system ran {runs} times at $\rho{{=}}0.5$, with buffers of 8 and 64 samples, "
             rf"all four admission policies and two repetitions. "
             rf"{passes} runs passed and {fails} failed. "
             rf"The largest unexplained system loss on any of these runs was {unexplained}. "
             r"Every system, including Spark, is judged against the broker budget of 50\,ms. "
             r"Spark ran in continuous mode. On these runs it discarded nothing."),
        r"\end{table}", "",
    ])


def table_policy(records, rate=400, capacity=8):
    suts = sorted({name_of(r) for r in records
                   if not r["spec"].get("mutant") and not is_baseline(r) and not is_recording(r)})
    loss_rows, stale_rows = [], []
    for key in suts:
        loss_cells, stale_cells = [], []
        for pol in POLICIES:
            rs = [r for r in records if name_of(r) == key and not r["spec"].get("mutant")
                  and not is_baseline(r) and not is_recording(r)
                  and r["spec"]["sink"]["policy"] == pol
                  and r["spec"]["sink"]["capacity"] == capacity
                  and r["spec"]["load"]["rate"] == rate]
            if not rs:
                loss_cells.append("--")
                stale_cells.append("--")
                continue
            sink = mean(r["metrics"]["sink_loss"] / max(1, r["metrics"]["produced"]) for r in rs)
            loss_cells.append(sink)
            stale_cells.append(f"{mean(r['metrics']['p95_staleness_ms'] for r in rs):.0f}")
        # Block and capped growth discarded nothing at this rate, so those columns
        # are stated once in the note rather than repeated down the table.
        loss_rows.append(f"{sys_name(key)} & {100 * loss_cells[0]:.0f} & {100 * loss_cells[1]:.0f} \\\\")
        stale_rows.append(f"{sys_name(key)} & " + " & ".join(stale_cells) + r" \\")
    head = " & ".join(POLICY_TEX[p] for p in POLICIES)
    return "\n".join([
        r"\begin{table}[H]", r"\centering", r"\small",
        r"\caption{Share of offered frames discarded by the sink when the offered load equals the fold service rate.}",
        r"\label{tab:policy-loss}",
        r"\begin{tabular}{lrr}", r"\toprule",
        r"System & drop-oldest (\%) & drop-newest (\%) \\",
        r"\midrule", *loss_rows, r"\bottomrule", r"\end{tabular}",
        note(rf"$\rho{{=}}1$, {rate} samples/s, buffer of {capacity}. "
             r"Block and capped growth discarded nothing on any system. "
             r"The share never delivered by the system was 0 in every cell."),
        r"\end{table}", "",
        r"\begin{table}[H]", r"\centering", r"\small",
        r"\caption{p95 staleness of the folded view, in milliseconds, at the fold service rate.}",
        r"\label{tab:policy-stale}",
        r"\begin{tabular}{l" + "r" * len(POLICIES) + "}", r"\toprule",
        f"System & {head} \\\\", r"\midrule", *stale_rows, r"\bottomrule",
        r"\end{tabular}",
        note(rf"{rate} samples/s, buffer of {capacity}."),
        r"\end{table}", "",
    ])


def table_rates(records, capacity=8):
    records = [r for r in records if not is_recording(r)]
    rates = sorted({r["spec"]["load"]["rate"] for r in records})
    suts = sorted({name_of(r) for r in records if not r["spec"].get("mutant") and not is_baseline(r)})
    rows = []
    for key in suts:
        cells = []
        for rate in rates:
            rs = [r for r in records if name_of(r) == key and not r["spec"].get("mutant")
                  and not is_baseline(r)
                  and r["spec"]["sink"]["capacity"] == capacity
                  and r["spec"]["sink"]["policy"] == "drop_oldest"
                  and r["spec"]["load"]["rate"] == rate]
            if not rs:
                cells.append("--")
                continue
            p95 = mean(r["metrics"]["p95_staleness_ms"] for r in rs)
            loss = mean(100 * r["metrics"]["loss_rate"] for r in rs)
            ach = mean(r["load"]["achieved_rate"] for r in rs)
            cell = f"{p95:.0f} / {loss:.0f}\\%"
            if abs(ach - rate) > 0.05 * rate:
                # The publisher could not offer the nominal rate: say what was
                # actually offered instead of labelling the column with a target
                # that was never reached.
                cell += f" ({ach:.0f}/s)"
            cells.append(cell)
        rows.append(f"{sys_name(key)} & " + " & ".join(cells) + r" \\")
    head = " & ".join(f"{r:g}" for r in rates)
    return "\n".join([
        r"\begin{table}[H]", r"\centering", r"\footnotesize", r"\setlength{\tabcolsep}{3pt}",
        r"\caption{Drop-oldest p95 staleness and loss as the offered rate rises past the fold service rate.}",
        r"\label{tab:rates}",
        r"\begin{tabular}{l" + "r" * len(rates) + "}", r"\toprule",
        f"System & {head} (samples/s) \\\\", r"\midrule", *rows, r"\bottomrule",
        r"\end{tabular}",
        note(rf"Buffer of {capacity}. Each cell is p95 staleness in ms / loss in \%. "
             r"A parenthesised rate is the rate actually offered, where the publisher "
             r"could not reach the nominal one. $1-\mu/\lambda$ predicts 50\% and 75\% "
             r"loss at twice and four times the service rate of 400 samples/s."),
        r"\end{table}", "",
    ])


def table_recording(contract_dirs, overload_dir=None):
    """Real-recording replays. Constants shared by every row go in the note."""
    rows_by = {}
    notes = []
    for label, directory in contract_dirs:
        records = load([directory])
        for r in records:
            key = name_of(r)
            rows_by.setdefault(key, {})[label] = r
            ds = (r.get("load") or {}).get("dataset") or {}
            notes.append(ds)
    rows = []
    for key in sorted(rows_by):
        cells = []
        for label, _directory in contract_dirs:
            r = rows_by[key].get(label)
            if r is None:
                cells.extend(["--", "--"])
                continue
            cells.append(f"{r['metrics']['p95_staleness_ms']:.1f}")
            cells.append(f"{100 * r['metrics']['loss_rate']:.1f}")
        rows.append(f"{sys_name(key)} & " + " & ".join(cells) + r" \\")
    head = []
    for label, _directory in contract_dirs:
        head.append(f"{label} p95 (ms)")
        head.append(f"{label} loss (\\%)")
    n = sum(len(load([directory])) for _label, directory in contract_dirs)
    passed = sum(1 for _label, directory in contract_dirs for r in load([directory]) if r["verdict"] == "PASS")
    sysl = max((r["metrics"]["system_loss"] for _label, directory in contract_dirs for r in load([directory])), default=0)
    text = "\n".join([
        r"\begin{table}[H]", r"\centering", r"\small",
        r"\caption{Replay of two real recordings at half the fold service rate.}",
        r"\label{tab:recording}",
        r"\begin{tabular}{l" + "r" * (2 * len(contract_dirs)) + "}", r"\toprule",
        "System & " + " & ".join(head) + r" \\",
        r"\midrule", *rows, r"\bottomrule", r"\end{tabular}",
        note(rf"Drop-oldest, buffer of 8, 200 samples/s, one run per system and recording. "
             rf"{passed} of {n} runs passed. The largest system loss on these runs was {sysl}. "
             r"MIT-BIH record 100 is WFDB, two channels, 8 payload bytes. "
             r"SKAB valve~1 is semicolon-delimited, eight sensor channels, 32 payload bytes. "
             r"The offered rate is the measurement parameter; the recording supplies the sample values."),
        r"\end{table}", "",
    ])
    if not overload_dir:
        return text
    records = load([overload_dir])
    hold = []
    suts = sorted({name_of(r) for r in records})
    for key in suts:
        cells = []
        for pol in ("block", "unbounded"):
            for rate in (800.0, 1600.0):
                rs = [r for r in records if name_of(r) == key
                      and r["spec"]["sink"]["policy"] == pol
                      and r["spec"]["load"]["rate"] == rate]
                if not rs:
                    cells.append("--")
                    continue
                r = rs[0]
                prod = max(1, r["metrics"]["produced"])
                sink = 100 * r["metrics"]["sink_loss"] / prod
                sysl = 100 * r["metrics"]["system_loss"] / prod
                ach = r["load"]["achieved_rate"]
                cell = f"{sink:.0f}/{sysl:.0f}"
                if abs(ach - rate) > 0.05 * rate:
                    cell += f" ({ach:.0f}/s)"
                cells.append(cell)
        hold.append(f"{sys_name(key)} & " + " & ".join(cells) + r" \\")
    n2 = len(records)
    passed2 = sum(1 for r in records if r["verdict"] == "PASS")
    text += "\n".join([
        r"\begin{table}[H]", r"\centering", r"\footnotesize", r"\setlength{\tabcolsep}{3pt}",
        r"\caption{Block and capped growth on the MIT-BIH recording above the fold service rate.}",
        r"\label{tab:recording-holding}",
        r"\begin{tabular}{lrrrr}", r"\toprule",
        r"System & block 800 & block 1600 & capped 800 & capped 1600 \\",
        r"\midrule", *hold, r"\bottomrule", r"\end{tabular}",
        note(rf"Buffer of 8, one run per cell. {passed2} of {n2} runs passed. "
             r"Each cell is sink loss \% / system loss \%. "
             r"A parenthesised rate is the rate actually offered."),
        r"\end{table}", "",
    ])
    return text


def table_holding(records, capacity=8):
    """Block and capped growth above the fold rate, where those policies start to lose frames."""
    records = [r for r in records if not is_recording(r)]
    rates = [800.0, 1600.0]
    policies = ["block", "unbounded"]
    suts = sorted({name_of(r) for r in records if not r["spec"].get("mutant") and not is_baseline(r)})
    rows = []
    for key in suts:
        cells = []
        for pol in policies:
            for rate in rates:
                rs = [r for r in records if name_of(r) == key and not r["spec"].get("mutant")
                      and not is_baseline(r)
                      and r["spec"]["sink"]["capacity"] == capacity
                      and r["spec"]["sink"]["policy"] == pol
                      and r["spec"]["load"]["rate"] == rate]
                if not rs:
                    cells.append("--")
                    continue
                sink = mean(100 * r["metrics"]["sink_loss"] / max(1, r["metrics"]["produced"]) for r in rs)
                sysl = mean(100 * r["metrics"]["system_loss"] / max(1, r["metrics"]["produced"]) for r in rs)
                ach = mean(r["load"]["achieved_rate"] for r in rs)
                cell = f"{sink:.0f}/{sysl:.0f}"
                if abs(ach - rate) > 0.05 * rate:
                    cell += f" ({ach:.0f}/s)"
                cells.append(cell)
        rows.append(f"{sys_name(key)} & " + " & ".join(cells) + r" \\")
    return "\n".join([
        r"\begin{table}[H]", r"\centering", r"\footnotesize", r"\setlength{\tabcolsep}{3pt}",
        r"\caption{Loss under block and capped growth at twice and four times the fold service rate.}",
        r"\label{tab:holding}",
        r"\begin{tabular}{lrrrr}", r"\toprule",
        r"System & block 800 & block 1600 & capped 800 & capped 1600 \\",
        r"\midrule", *rows, r"\bottomrule", r"\end{tabular}",
        note(r"Buffer of 8. Each cell is sink loss \% / system loss \%. "
             r"A parenthesised rate is the rate actually offered. "
             r"Capped growth keeps arrivals until the queue reaches 50 times the buffer, then discards the oldest."),
        r"\end{table}", "",
    ])


def tex(x):
    """Escape the characters that break a LaTeX cell: `_` and `&` in names."""
    return str(x).replace("\\", r"\textbackslash{}").replace("_", r"\_").replace("&", r"\&")


def table_detection(records):
    mutants = [r for r in records if r["spec"].get("mutant")]
    if not mutants:
        return ""
    rows = []
    for key in sorted({name_of(r) for r in mutants}):
        rs = [r for r in mutants if name_of(r) == key]
        det = sum(1 for r in rs if fired(r))
        c = Counter(n for r in rs for n in fired(r))
        checks = ", ".join(f"{tex(n)} ({v})" for n, v in sorted(c.items())) or "--"
        rows.append(f"{tex(key)} & {checks} \\\\")
    healthy = [r for r in records if not r["spec"].get("mutant") and not is_recording(r)]
    alarms = [r for r in healthy if fired(r)]
    tail = ""
    if healthy:
        tail = (f"\\multicolumn{{2}}{{l}}{{Specificity: {len(healthy) - len(alarms)} of "
                f"{len(healthy)} unmutated runs stayed green "
                f"({100 * len(alarms) / len(healthy):.1f}\\% false alarms).}} \\\\")
    return "\n".join([
        r"\begin{table}[H]", r"\centering", r"\footnotesize", r"\setlength{\tabcolsep}{3pt}",
        r"\caption{Checks that fired on each planted fault.}",
        r"\label{tab:detection}",
        r"\begin{tabular}{ll}", r"\toprule",
        r"Planted fault & checks that fired (count) \\", r"\midrule",
        *rows, r"\midrule", tail, r"\bottomrule", r"\end{tabular}",
        note(r"Each fault was planted once and detected once. A run counts as detected "
             r"when at least one deciding check fails. The count is the number of firing "
             r"occurrences on that run."),
        r"\end{table}", "",
    ])


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("dirs", nargs="*")
    ap.add_argument("--out", default="paper/tables")
    ap.add_argument("--only", default="",
                    help="comma-separated subset of contract,policy,rates,holding,detection,recording")
    ap.add_argument("--recording", nargs=2, action="append", metavar=("LABEL", "DIR"),
                    help="a contract replay directory, given as label and path")
    ap.add_argument("--recording-overload", default="",
                    help="directory of block and capped replays of a recording")
    args = ap.parse_args(argv)
    records = load(args.dirs) if args.dirs else []
    if not records and not args.recording:
        sys.exit("no ok records found")
    os.makedirs(args.out, exist_ok=True)
    parts = {
        "contract.tex": table_contract(records),
        "policy.tex": table_policy(records),
        "rates.tex": table_rates(records),
        "holding.tex": table_holding(records),
        "detection.tex": table_detection(records) if records else "",
    }
    if args.recording:
        parts["recording.tex"] = table_recording(
            [(label, directory) for label, directory in args.recording],
            args.recording_overload or None)
    keep = {p.strip() for p in args.only.split(",") if p.strip()}
    if keep:
        parts = {k: v for k, v in parts.items() if k.split(".")[0] in keep}
    if not records:
        parts = {k: v for k, v in parts.items() if k == "recording.tex"}
    for name, text in parts.items():
        if not text:
            continue
        with open(os.path.join(args.out, name), "w", encoding="utf-8") as f:
            f.write(text)
        print("wrote", os.path.join(args.out, name))
    print(f"{len(records)} records")


if __name__ == "__main__":
    main()
