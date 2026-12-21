"""Command line entry point.

    svprobe list
    svprobe run --sut redis --address 10.0.0.5:6379 --rate 600 --duration 8
    svprobe campaign --config campaign.json --out runs/
    svprobe report --runs runs/ --out report/
    svprobe rescore --runs runs/ --write
    svprobe selfcheck
"""

from __future__ import annotations

import argparse
import json
import os
import sys

from . import campaign as campaign_mod
from .adapters import names as adapter_names
from .runner import run, run_campaign
from .spec import LoadSpec, RunSpec, SinkSpec


def _add_common(p: argparse.ArgumentParser) -> None:
    p.add_argument("--sut", default="loopback", help="adapter name, or base+mutant")
    p.add_argument("--address", default="", help="host:port of the system under test")
    p.add_argument("--rate", type=float, default=600.0, help="offered samples per second")
    p.add_argument("--duration", type=float, default=8.0, help="seconds of offered load")
    p.add_argument("--channels", type=int, default=4)
    p.add_argument("--capacity", type=int, default=8, help="bounded queue size, samples")
    p.add_argument("--policy", default="drop_oldest",
                   choices=["drop_oldest", "drop_newest", "block", "unbounded"])
    p.add_argument("--tick", type=float, default=0.020, help="fold period, seconds")
    p.add_argument("--fold-batch", type=int, default=0,
                   help="samples folded per tick; 0 folds up to one queue's worth")
    p.add_argument("--burst", type=float, default=1.0, help="burst factor")
    p.add_argument("--outage-at", type=float, default=-1.0)
    p.add_argument("--outage", type=float, default=0.0)
    p.add_argument("--sla-p95-ms", type=float, default=50.0)
    p.add_argument("--sla-p99-ms", type=float, default=200.0)
    p.add_argument("--recovery-budget", type=float, default=2.0)
    p.add_argument("--sla-max-freeze", type=float, default=1.0,
                   help="longest time the view may go without an update during the load, s")
    p.add_argument("--no-sla", action="store_true", help="report SLA checks as advisory")
    p.add_argument("--mutant", default="", help="sink mutant, e.g. stale_view")
    p.add_argument("--settle", type=float, default=1.5, help="seconds to keep draining after load")
    p.add_argument("--dataset", default="", help="recording whose samples fill the payload")
    p.add_argument("--dataset-format", default="auto",
                   help="auto, delimited, json, jsonl, npy, wfdb, edf, hdf5, mat, mseed")
    p.add_argument("--dataset-option", action="append", default=[], metavar="K=V",
                   help="dataset override, repeatable: delimiter, columns, header, sample_rate_hz")
    p.add_argument("--option", action="append", default=[], metavar="K=V",
                   help="adapter option, repeatable")
    p.add_argument("--json-out", default="", help="write the raw record here")


def _spec_from_args(a: argparse.Namespace) -> RunSpec:
    return RunSpec(
        sut=a.sut,
        address=a.address,
        load=LoadSpec(duration_s=a.duration, rate=a.rate, channels=a.channels,
                      burst_factor=a.burst, outage_at_s=a.outage_at, outage_s=a.outage,
                      dataset_path=a.dataset, dataset_format=a.dataset_format,
                      dataset_options=_options(a.dataset_option)),
        sink=SinkSpec(capacity=a.capacity, policy=a.policy, tick_s=a.tick,
                      fold_batch=a.fold_batch),
        sla_p95_staleness_ms=a.sla_p95_ms,
        sla_p99_latency_ms=a.sla_p99_ms,
        recovery_budget_s=a.recovery_budget,
        sla_max_freeze_s=a.sla_max_freeze,
        enforce_sla=not a.no_sla,
        mutant=a.mutant,
    )


def _options(pairs: list[str]) -> dict:
    out = {}
    for pair in pairs:
        key, _, value = pair.partition("=")
        if value.lower() in ("true", "false"):
            out[key] = value.lower() == "true"
        else:
            try:
                out[key] = int(value)
            except ValueError:
                try:
                    out[key] = float(value)
                except ValueError:
                    out[key] = value
    return out


def _print_checks(record: dict) -> None:
    print(f"\n  verdict: {record['verdict']}   ({record['slug']})")
    for c in record["checks"]:
        flag = "ok  " if c["passed"] else "FAIL"
        adv = " (advisory)" if c["advisory"] else ""
        print(f"  {flag} {c['name']:<18} value={c['value']!s:<12} limit={c['limit']!s:<8}{adv}  {c['detail']}")


def cmd_run(args) -> int:
    spec = _spec_from_args(args)
    record = run(spec, adapter_options=_options(args.option), settle_s=args.settle)
    if record["status"] != "ok":
        print(f"run failed: {record.get('error')}", file=sys.stderr)
        if record.get("traceback"):
            print(record["traceback"], file=sys.stderr)
        return 2
    m = record["metrics"]
    print(f"produced {m['produced']}  delivered {m['delivered']}  "
          f"sink_loss {m['sink_loss']}  system_loss {m['system_loss']}")
    print(f"rho {m['rho']}  p95 staleness {m['p95_staleness_ms']} ms  "
          f"p99 latency {m['p99_latency_ms']} ms  folds {m['folds']}")
    print(f"adapter {record['adapter']['name']}: {record['adapter']['stats']}")
    _print_checks(record)
    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as f:
            json.dump(record, f, indent=1, default=str)
        print(f"\nrecord -> {args.json_out}")
    return 0 if record["verdict"] == "PASS" else 1


def cmd_campaign(args) -> int:
    cfg = campaign_mod.load(args.config)
    specs = campaign_mod.build_specs(cfg, _options(args.override))
    print(f"{len(specs)} runs -> {args.out}")
    run_campaign(specs, args.out)
    return 0


def cmd_rescore(args) -> int:
    from . import checks as checks_mod
    changed = total = 0
    for name in sorted(os.listdir(args.runs)):
        path = os.path.join(args.runs, name)
        if not name.endswith(".json") or name == "index.json":
            continue
        with open(path, encoding="utf-8") as f:
            text = f.read()
        record = json.loads(text)
        if record.get("status", "ok") != "ok" or "sink" not in record:
            continue
        total += 1
        before = record.get("verdict")
        checks_mod.rescore(record)
        if record["verdict"] != before:
            changed += 1
            failed = [c["name"] for c in record["checks"] if not c["passed"] and not c["advisory"]]
            print(f"  {before} -> {record['verdict']}  {name}  {', '.join(failed)}")
        if args.write:
            with open(path, "w", encoding="utf-8", newline="\n") as f:
                json.dump(record, f, indent=1, default=str)
                if text.endswith("\n"):
                    f.write("\n")
    print(f"{total} records, {changed} verdicts changed" + ("" if args.write else " (dry run; --write to save)"))
    return 0


def cmd_report(args) -> int:
    from .report import build_report
    path = build_report(args.runs, args.out, title=args.title)
    print(f"report -> {path}")
    return 0


def cmd_inspect(args) -> int:
    from .datasets import DatasetError, recognize
    try:
        info = recognize(args.path, args.dataset_format, _options(args.dataset_option))
    except (DatasetError, OSError) as exc:
        print(f"inspect failed: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(info.as_dict(), indent=2))
    return 0 if info.readable else 1


def cmd_list(args) -> int:
    for name in adapter_names():
        try:
            cls = __import__("streamviz_probe.adapters", fromlist=["get"]).get(name)
        except Exception as exc:  # missing optional client
            print(f"  {name:<10} unavailable ({exc})")
            continue
        req = ", ".join(cls.requires) or "stdlib"
        print(f"  {name:<10} needs: {req}")
    return 0


def cmd_selfcheck(args) -> int:
    """Four policies against the in-process adapter: no external service needed."""
    ok = True
    for policy in ("drop_oldest", "drop_newest", "block", "unbounded"):
        spec = RunSpec(sut="loopback", load=LoadSpec(duration_s=3.0, rate=300.0),
                       sink=SinkSpec(capacity=8, policy=policy, tick_s=0.020),
                       sla_p95_staleness_ms=50.0, enforce_sla=False)
        rec = run(spec, settle_s=0.5)
        flags = " ".join(f"{c['name']}={'ok' if c['passed'] else 'FAIL'}"
                         for c in rec["checks"] if not c["advisory"])
        ok = ok and rec["verdict"] == "PASS"
        print(f"  {policy:<12} {rec['verdict']}  {flags}")
    print("selfcheck", "PASS" if ok else "FAIL")
    return 0 if ok else 1


def cmd_serve(args) -> int:
    from .web import serve
    httpd = serve(host=args.host, port=args.port, runs_dir=args.runs,
                  campaigns_dir=args.campaigns, report_dir=args.report_dir)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nstopping")
    finally:
        httpd.shutdown()
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="svprobe",
                                description="Probe loss and freshness contracts of a streaming system.")
    sub = p.add_subparsers(dest="cmd", required=True)

    r = sub.add_parser("run", help="one probe run")
    _add_common(r)
    r.set_defaults(func=cmd_run)

    c = sub.add_parser("campaign", help="run a campaign file")
    c.add_argument("--config", required=True)
    c.add_argument("--out", required=True)
    c.add_argument("--override", action="append", default=[], metavar="K=V")
    c.set_defaults(func=cmd_campaign)

    rep = sub.add_parser("report", help="build a report from a run directory")
    rep.add_argument("--runs", required=True, nargs="+",
                     help="one or more run directories")
    rep.add_argument("--out", required=True)
    rep.add_argument("--title", default="StreamViz probe report")
    rep.set_defaults(func=cmd_report)

    rs = sub.add_parser("rescore", help="re-apply the current checks to stored records")
    rs.add_argument("--runs", required=True, help="run directory")
    rs.add_argument("--write", action="store_true", help="save the new checks and verdicts")
    rs.set_defaults(func=cmd_rescore)

    ins = sub.add_parser("inspect", help="recognise a recording and print its layout")
    ins.add_argument("path")
    ins.add_argument("--dataset-format", default="auto")
    ins.add_argument("--dataset-option", action="append", default=[], metavar="K=V")
    ins.set_defaults(func=cmd_inspect)

    ls = sub.add_parser("list", help="list adapters and their client requirement")
    ls.set_defaults(func=cmd_list)

    sc = sub.add_parser("selfcheck", help="run the four policies against the in-process adapter")
    sc.set_defaults(func=cmd_selfcheck)

    sv = sub.add_parser("serve", help="local web UI: configure runs, read the report")
    sv.add_argument("--host", default="127.0.0.1",
                    help="bind address; anyone who can reach it can start load")
    sv.add_argument("--port", type=int, default=8765)
    sv.add_argument("--runs", default="runs", help="directory holding run records")
    sv.add_argument("--campaigns", default="campaigns", help="directory holding campaign files")
    sv.add_argument("--report-dir", default=None)
    sv.set_defaults(func=cmd_serve)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
