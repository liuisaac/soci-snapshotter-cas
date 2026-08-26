#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
WORK=${1:-"$ROOT/.performance"}
RESULTS="$WORK/results"
FIXTURES="$WORK/fixtures"

cd "$ROOT"
rm -rf "$WORK"
mkdir -p "$RESULTS" "$FIXTURES"

make clean test vet race build

{
  date -u
  uname -a
  go version
  command -v lscpu >/dev/null && lscpu | sed -n '1,25p' || true
} > "$RESULTS/environment.txt"

GOMAXPROCS=${GOMAXPROCS:-4} go test ./pkg/chunker -run '^$' \
  -bench 'BenchmarkFastCDC(ReferenceV01|Optimized)$' -benchtime=3x -benchmem -count=5 \
  | tee "$RESULTS/fastcdc-before-after.txt"

GOMAXPROCS=${GOMAXPROCS:-4} go test ./pkg/chunker -run '^$' \
  -bench '^BenchmarkProductionProfiles$' -benchtime=2x -benchmem -count=3 \
  | tee "$RESULTS/chunker-profiles.txt"

GOMAXPROCS=${GOMAXPROCS:-4} go test ./benchmarks -run '^$' \
  -bench 'BenchmarkWarmRead4KiB|BenchmarkColdReadCoalescing8MiB|BenchmarkPublication1MiB|BenchmarkWarmSequential8MiBByChunkSize|BenchmarkColdMissReadCoalescingComparison' \
  -benchtime=3x -benchmem -count=3 \
  | tee "$RESULTS/runtime-paths.txt"

./bin/scas-fixture -output-dir "$FIXTURES" -stable-mib 16 -changed-mib 32
for i in 1 2 3; do
  ./bin/scas-eval -base "$FIXTURES/base.tar" -candidate "$FIXTURES/candidate.tar" \
    -algorithms fastcdc,nseq-1m,fixed > "$RESULTS/algorithms-$i.json"
done

: > "$RESULTS/fastcdc-target-grid.jsonl"
for target in 262144 524288 1048576 2097152; do
  min=$((target / 4))
  max=$((target * 4))
  for i in 1 2 3; do
    ./bin/scas-eval -base "$FIXTURES/base.tar" -candidate "$FIXTURES/candidate.tar" \
      -algorithms fastcdc -min "$min" -target "$target" -max "$max" \
      -whole-file-max 1048576 | tr -d '\n' >> "$RESULTS/fastcdc-target-grid.jsonl"
    echo >> "$RESULTS/fastcdc-target-grid.jsonl"
  done
done

python3 "$ROOT/scripts/summarize_selection.py" "$RESULTS"
printf '\nPerformance artifacts: %s\n' "$RESULTS"
