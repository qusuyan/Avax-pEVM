#!/usr/bin/env bash
# Replays the same repacked blocks several times, from a fresh copy of the
# snapshot each time, recording the per-transaction op-latency log of every
# run: <output>/op-latency-log-<run>.csv, ready for
#   python3 scripts/analysis/op_latency_breakdown.py <output>/op-latency-log-{1,2,3}.csv
# Based on scripts/reexec_repacked.sh.
#
#   scripts/reexec_op_latency_runs.sh -s <snapshot> -p <work dir> -b <block dir> [-n runs] [-o output dir]
#                                     [-x start] [-y end] [-c config] [-w workers]
set -euo pipefail

WORK_DIR="/tmp/avalanche-reexecute"
START_BLOCK="67000001"
END_BLOCK="69000000"
CONFIG="firewood+parallel-deterministic-prebuilt-delta"
WORKERS="16"
RUNS="3"
OUTPUT_DIR="output/op-latency/"
STATE_DIR=""
BLOCK_DIR=""

OPTIONS=$(getopt -o b:s:p:x:y:c:o:w:n: --long blocks:,snapshot:,path:,start:,end:,config:,output:,workers:,runs: -- "$@")
eval set -- "$OPTIONS"
while true; do
  case "$1" in
    --blocks|-b)    BLOCK_DIR="$2";     shift 2 ;;
    --snapshot|-s)  STATE_DIR="$2";     shift 2 ;;
    --path|-p)      WORK_DIR="$2";      shift 2 ;;
    --start|-x)     START_BLOCK="$2";   shift 2 ;;
    --end|-y)       END_BLOCK="$2";     shift 2 ;;
    --config|-c)    CONFIG="$2";        shift 2 ;;
    --workers|-w)   WORKERS="$2";       shift 2 ;;
    --runs|-n)      RUNS="$2";          shift 2 ;;
    --output|-o)    OUTPUT_DIR="$2";    shift 2 ;;
    --) shift; break ;;
    *) break ;;
  esac
done

# BLOCK_DIR is the repacked block directory itself (every run replays the same blocks).
if [[ -z "$STATE_DIR" || -z "$BLOCK_DIR" ]]; then
  echo "Error: need --snapshot and --blocks"
  exit 1
fi
mkdir -p "$OUTPUT_DIR"
OUTPUT_DIR=$(realpath "$OUTPUT_DIR")
for i in $(seq 1 "$RUNS"); do
  if [[ -e "$OUTPUT_DIR/op-latency-log-$i.csv" ]]; then
    echo "Error: $OUTPUT_DIR/op-latency-log-$i.csv already exists"
    exit 1
  fi
done

# Set up: disable hyperthreading, set CPU governor to performance
echo off | sudo tee /sys/devices/system/cpu/smt/control
sudo cpupower frequency-set -g performance

# Build once, so that every run uses the same binary.
BIN="$OUTPUT_DIR/reexecute"
go build -o "$BIN" github.com/ava-labs/avalanchego/tests/reexecute/c

for i in $(seq 1 "$RUNS"); do
  echo "Run $i of $RUNS: $CONFIG, workers: $WORKERS (blocks: $BLOCK_DIR)"
  rm -rf "$WORK_DIR"
  cp -r "$STATE_DIR" "$WORK_DIR"
  chmod +w -R "$WORK_DIR"

  export CORETH_PER_BLOCK_TIMING_LOG_FILE="$OUTPUT_DIR/$CONFIG-$WORKERS-$i.csv"
  sudo sh -c 'sync; echo 1 > /proc/sys/vm/drop_caches'
  taskset -c 0-15 "$BIN" \
    --current-state-dir="$WORK_DIR" \
    --block-dir="$BLOCK_DIR" \
    --start-block="$START_BLOCK" \
    --end-block="$END_BLOCK" \
    --config="$CONFIG" \
    --parallel-workers="$WORKERS" \
    --repacked \
    --op-latency-output-file="$OUTPUT_DIR/op-latency-log-$i.csv"
done
rm -rf "$WORK_DIR"
