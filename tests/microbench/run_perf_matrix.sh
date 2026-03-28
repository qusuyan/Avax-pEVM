#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BIN_PATH="${BIN_PATH:-/tmp/microbench.test}"
OUT_PATH="${OUT_PATH:-$ROOT_DIR/perf_matrix.tsv}"
BENCH_PATH="${BENCH_PATH:-^BenchmarkParallelEVM$/^parallel_w%s_delta$/^numkeys_1$/^txperblock_100$/^zipf_0.0$/^op_read$}"
LOCK_VALUES=(${LOCK_VALUES:-0 1})
GOMAXPROCS_VALUES=(${GOMAXPROCS_VALUES:-2 4 8 32})
WORKER_VALUES=(${WORKER_VALUES:-1 2 4 6 8})
EVENTS="${EVENTS:-task-clock,context-switches,cpu-migrations,page-faults,cache-references,cache-misses,LLC-loads,LLC-load-misses}"

cd "$ROOT_DIR"
go test -c -o "$BIN_PATH"

echo -e 'lock\tgomaxprocs\tworkers\tns_op\tcommit_ms\texec_ms\treexec\tvalidation_ms\ttask_clock_ms\tctx_switches\tcpu_migrations\tpage_faults\tcache_refs\tcache_misses\tllc_loads\tllc_load_misses' > "$OUT_PATH"

for lock in "${LOCK_VALUES[@]}"; do
	for gomaxprocs in "${GOMAXPROCS_VALUES[@]}"; do
		for workers in "${WORKER_VALUES[@]}"; do
			bench="$(printf "$BENCH_PATH" "$workers")"
			echo "running lock=$lock gomaxprocs=$gomaxprocs workers=$workers"
			env PEVM_LOCK_OSTHREAD="$lock" PEVM_BENCH_GOMAXPROCS="$gomaxprocs" \
				perf stat -x $'\t' -e "$EVENTS" -o /tmp/perf_case.tsv -- \
				"$BIN_PATH" -test.run '^$' -test.bench "$bench" -test.benchtime=1x -test.count=1 \
				>/tmp/bench_case.out

			ns_op="$(awk '/BenchmarkParallelEVM/ {print $3}' /tmp/bench_case.out)"
			commit_ms="$(awk '/BenchmarkParallelEVM/ {print $5}' /tmp/bench_case.out)"
			exec_ms="$(awk '/BenchmarkParallelEVM/ {print $7}' /tmp/bench_case.out)"
			reexec="$(awk '/BenchmarkParallelEVM/ {print $9}' /tmp/bench_case.out)"
			validation_ms="$(awk '/BenchmarkParallelEVM/ {print $11}' /tmp/bench_case.out)"
			task_clock="$(awk -F '\t' '$3=="task-clock" {print $1}' /tmp/perf_case.tsv)"
			ctx="$(awk -F '\t' '$3=="context-switches" {print $1}' /tmp/perf_case.tsv)"
			mig="$(awk -F '\t' '$3=="cpu-migrations" {print $1}' /tmp/perf_case.tsv)"
			pf="$(awk -F '\t' '$3=="page-faults" {print $1}' /tmp/perf_case.tsv)"
			cref="$(awk -F '\t' '$3=="cache-references" {print $1}' /tmp/perf_case.tsv)"
			cmiss="$(awk -F '\t' '$3=="cache-misses" {print $1}' /tmp/perf_case.tsv)"
			llcl="$(awk -F '\t' '$3=="LLC-loads" {print $1}' /tmp/perf_case.tsv)"
			llcm="$(awk -F '\t' '$3=="LLC-load-misses" {print $1}' /tmp/perf_case.tsv)"

			echo -e "${lock}\t${gomaxprocs}\t${workers}\t${ns_op}\t${commit_ms}\t${exec_ms}\t${reexec}\t${validation_ms}\t${task_clock}\t${ctx}\t${mig}\t${pf}\t${cref}\t${cmiss}\t${llcl}\t${llcm}" >> "$OUT_PATH"
		done
	done
done

echo "wrote $OUT_PATH"
