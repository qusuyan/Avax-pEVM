#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BENCH_PATH="${BENCH_PATH:-^BenchmarkRepackEndToEndMicrobench$}"
BENCHTIME="${BENCHTIME:-1x}"
COUNT="${COUNT:-1}"

cd "$ROOT_DIR"
go test -run '^$' -bench "$BENCH_PATH" -benchtime="$BENCHTIME" -count="$COUNT"
