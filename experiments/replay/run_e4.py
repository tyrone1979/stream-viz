"""E4: write the deterministic measurement-contract report.

    python -m experiments.replay.run_e4

Exits 1 when any assertion fails. The raw assertions are kept either way.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from experiments.replay.session import code_stamp, host_info, write_json  # noqa: E402
from tests.measurement_oracle.harness import run_all_cases  # noqa: E402

OUT = _ROOT / "measurements" / "ist" / "E4_measurement_validation"
REPORT = _ROOT / "research" / "ist_migration" / "E4_validation_report.md"


def _markdown(report: dict) -> str:
    lines = [
        "# E4 measurement-contract validation",
        "",
        f"Passed {report['passed']} / {report['passed'] + report['failed']}.",
        f"Host: {report['host']['hostname']}. Python {report['host']['python']}.",
        "",
        "The expected FIFO contents were produced by `tests/measurement_oracle/oracle.py`, which does not import `src.buffers`. Block timeout uses `block_budget = 0`, so the timeout path is taken on the first check. Capped-growth uses growth 2 and capacity 2 so the hard-cap path has to drop a packet. Post-fold staleness is `fold_clock - source timestamp of the newest sample in that fold`. The loopback case records UDP loss and still requires the frame conservation identity.",
        "",
        "| Assertion | Expected | Observed | Result |",
        "| --- | --- | --- | --- |",
    ]
    for row in report["assertions"]:
        mark = "pass" if row["passed"] else "FAIL"
        lines.append(
            f"| {row['name']} | `{row['expected']}` | `{row['observed']}` | {mark} |"
        )
    lines.append("")
    if report["ok"]:
        lines.append("Every assertion passed.")
    else:
        lines.append("At least one assertion failed. Those rows are part of the result and were not removed.")
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    report = run_all_cases()
    report["commit"] = code_stamp()
    report["host"] = host_info()
    report["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    write_json(OUT / "oracle_results.json", report)
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(_markdown(report), encoding="utf-8")
    print(f"E4 {report['passed']} passed, {report['failed']} failed", flush=True)
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
