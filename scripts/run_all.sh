#!/usr/bin/env bash
# Run every campaign and rebuild the report. Meant to run on the probe host,
# with the systems under test already listening at the addresses in campaigns/*.json.
#
#   ./scripts/run_all.sh [out-dir]
#
# The addresses in the shipped campaign files point at a private testbed; edit them
# (or pass --override) before running elsewhere.
set -eu
HERE="$(cd "$(dirname "$0")/.." && pwd)"
OUT="${1:-$HERE/runs}"
cd "$HERE"

for c in contract overload mutation; do
  echo "== $c"
  svprobe campaign --config "campaigns/$c.json" --out "$OUT/$c"
done

echo "== report"
svprobe report --runs "$OUT/contract" "$OUT/overload" "$OUT/mutation" --out "$OUT/report"
echo "report -> $OUT/report/report.md"
