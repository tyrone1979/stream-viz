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


def sys_name(key):
    return SYSTEM_TEX.get(key, key.replace("_", r"\_"))


def table_contract(records):
    rows = []
    by = defaultdict(list)
    for r in records:
        if not r["spec"].get("mutant") and not is_baseline(r) and r["spec"]["load"]["rate"] == 200:
            by[name_of(r)].append(r)
    for key in sorted(by):
        rs = by[key]
        v = Counter(r["verdict"] for r in rs)
        p95 = max(r["metrics"]["p95_staleness_ms"] for r in rs)
        loss = max(r["metrics"]["loss_rate"] for r in rs)
        sysl = max(r["metrics"]["system_loss"] for r in rs)
        rows.append(f"{sys_name(key)} & {len(rs)} & {v.get('PASS', 0)}/{v.get('FAIL', 0)} & "
                    f"{p95:.1f} & {100 * loss:.1f} & {sysl} \\\\")
    return "\n".join([
        r"\begin{table}[t]", r"\centering", r"\small",
        r"\caption{Contract runs: every system under the same declared contract "
        r"($\rho{=}0.5$, a view buffer of 8 or 64 samples, all four admission policies, "
        r"two repetitions). A pass means every deciding check held. The two engines are "
        r"measured end to end through a deployed job and carry their own latency budget "
        r"(Flink the broker's 50\,ms, Spark 300\,ms for a 200\,ms micro-batch trigger).}",
        r"\label{tab:contract}",
        r"\begin{tabular}{lrrrrr}", r"\toprule",
        r"System & runs & pass/fail & worst p95 (ms) & worst loss & unexplained \\",
        r"\midrule", *rows, r"\bottomrule", r"\end{tabular}", r"\end{table}", "",
    ])


def table_policy(records, rate=400, capacity=8):
    suts = sorted({name_of(r) for r in records if not r["spec"].get("mutant") and not is_baseline(r)})
    loss_rows, stale_rows = [], []
    for key in suts:
        loss_cells, stale_cells = [], []
        for pol in POLICIES:
            rs = [r for r in records if name_of(r) == key and not r["spec"].get("mutant")
                  and not is_baseline(r)
                  and r["spec"]["sink"]["policy"] == pol
                  and r["spec"]["sink"]["capacity"] == capacity
                  and r["spec"]["load"]["rate"] == rate]
            if not rs:
                loss_cells.append("--")
                stale_cells.append("--")
                continue
            sink = mean(r["metrics"]["sink_loss"] / max(1, r["metrics"]["produced"]) for r in rs)
            sysl = mean(r["metrics"]["system_loss"] / max(1, r["metrics"]["produced"]) for r in rs)
            loss_cells.append(f"{100 * sink:.0f}/{100 * sysl:.0f}")
            stale_cells.append(f"{mean(r['metrics']['p95_staleness_ms'] for r in rs):.0f}")
        loss_rows.append(f"{sys_name(key)} & " + " & ".join(loss_cells) + r" \\")
        stale_rows.append(f"{sys_name(key)} & " + " & ".join(stale_cells) + r" \\")
    head = " & ".join(POLICY_TEX[p] for p in POLICIES)
    return "\n".join([
        r"\begin{table}[t]", r"\centering", r"\small",
        rf"\caption{{Where the frames go when the offered load equals the fold service rate "
        rf"($\rho{{=}}1$, {rate} samples/s, buffer of {capacity}). Each cell is "
        r"percentage of offered frames discarded by the sink / percentage never delivered "
        r"by the system.}",
        r"\label{tab:policy-loss}",
        r"\begin{tabular}{l" + "r" * len(POLICIES) + "}", r"\toprule",
        f"System & {head} \\\\", r"\midrule", *loss_rows, r"\bottomrule",
        r"\end{tabular}", r"\end{table}", "",
        r"\begin{table}[t]", r"\centering", r"\small",
        rf"\caption{{p95 staleness of the folded view at $\rho{{=}}1$ ({rate} samples/s, "
        rf"buffer of {capacity}), in milliseconds. At exactly the service rate the blocking "
        r"policy still keeps the view young on most systems; past it they age "
        r"without bound (Fig.~\ref{fig:stale}).}",
        r"\label{tab:policy-stale}",
        r"\begin{tabular}{l" + "r" * len(POLICIES) + "}", r"\toprule",
        f"System & {head} \\\\", r"\midrule", *stale_rows, r"\bottomrule",
        r"\end{tabular}", r"\end{table}", "",
    ])


def table_rates(records, capacity=8):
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
        r"\begin{table}[t]", r"\centering", r"\small",
        rf"\caption{{Drop-oldest at a buffer of {capacity}: p95 staleness (ms) / loss (\%) as "
        r"the offered rate rises past the fold service rate of 400 samples/s. A parenthesised "
        r"rate is the rate actually offered, where the publisher could not reach the nominal "
        r"one; $1-\mu/\lambda$ predicts 50\% and 75\% loss at twice and four times the service "
        r"rate.}",
        r"\label{tab:rates}",
        r"\begin{tabular}{l" + "r" * len(rates) + "}", r"\toprule",
        f"System & {head} (samples/s) \\\\", r"\midrule", *rows, r"\bottomrule",
        r"\end{tabular}", r"\end{table}", "",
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
        rows.append(f"{tex(key)} & {len(rs)} & {det}/{len(rs)} & {checks} \\\\")
    healthy = [r for r in records if not r["spec"].get("mutant")]
    alarms = [r for r in healthy if fired(r)]
    tail = ""
    if healthy:
        tail = (f"\\multicolumn{{4}}{{l}}{{Specificity: {len(healthy) - len(alarms)} of "
                f"{len(healthy)} unmutated runs stayed green "
                f"({100 * len(alarms) / len(healthy):.1f}\\% false alarms).}} \\\\")
    return "\n".join([
        r"\begin{table}[t]", r"\centering", r"\small",
        r"\caption{Planted faults and the checks that caught them. A run counts as detected "
        r"when at least one deciding check fails; the last column counts firing occurrences "
        r"over the runs of that fault.}",
        r"\label{tab:detection}",
        r"\begin{tabular}{lrrl}", r"\toprule",
        r"Planted fault & runs & detected & checks that fired (count) \\", r"\midrule",
        *rows, r"\midrule", tail, r"\bottomrule", r"\end{tabular}", r"\end{table}", "",
    ])


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("dirs", nargs="+")
    ap.add_argument("--out", default="paper/tables")
    ap.add_argument("--only", default="",
                    help="comma-separated subset of contract,policy,rates,detection")
    args = ap.parse_args(argv)
    records = load(args.dirs)
    if not records:
        sys.exit("no ok records found")
    os.makedirs(args.out, exist_ok=True)
    parts = {
        "contract.tex": table_contract(records),
        "policy.tex": table_policy(records),
        "rates.tex": table_rates(records),
        "detection.tex": table_detection(records),
    }
    keep = {p.strip() for p in args.only.split(",") if p.strip()}
    if keep:
        parts = {k: v for k, v in parts.items() if k.split(".")[0] in keep}
    for name, text in parts.items():
        if not text:
            continue
        with open(os.path.join(args.out, name), "w", encoding="utf-8") as f:
            f.write(text)
        print("wrote", os.path.join(args.out, name))
    print(f"{len(records)} records")


if __name__ == "__main__":
    main()
