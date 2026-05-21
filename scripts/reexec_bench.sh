#!/usr/bin/env bash

WORK_DIR="/tmp/avalanche-reexecute"
START_BLOCK="67000001"
END_BLOCK="69000000"
SERIAL_CONFIG="firewood+serial"
TEST_CONFIGS=(
  "firewood+parallel-deterministic-shared-gas-base"
  "firewood+parallel-deterministic-shared-gas-delta"
  "firewood+parallel-sequential-validate-base"
  "firewood+parallel-sequential-validate-delta"
  "firewood+parallel-block-stm-base"
  "firewood+parallel-block-stm-delta"
)
WORKERS=("1" "2" "4" "6" "8")
OUTPUT_DIR="output/"

OPTIONS=$(getopt -o b:s:p:x:y:c:o:w:f --long blocks:,snapshot:,path:,start:,end:,config:,output:,workers:,force,profile, -- "$@")
eval set -- "$OPTIONS"
while true; do
  case "$1" in
    --blocks|-b)    BLOCK_DIR="$2";     shift 2 ;;
    --snapshot|-s)  STATE_DIR="$2";     shift 2 ;;
    --path|-p)      WORK_DIR="$2";      shift 2 ;;
    --start|-x)     START_BLOCK="$2";   shift 2 ;;
    --end|-y)       END_BLOCK="$2";     shift 2 ;;
    --config|-c)    CONFIG="$2";        shift 2 ;;
    --workers|-w)   NUM_WORKERS="$2";   shift 2 ;;
    --output|-o)    OUTPUT_DIR="$2";    shift 2 ;;
    --force|-f)     FORCE=true;         shift;;
    --profile)      PROFILE=true;       shift;;
    --) shift; break ;;
    *) break ;;
  esac
done

# Set up: disable hyperthreading, set CPU governor to performance
echo off | sudo tee /sys/devices/system/cpu/smt/control
sudo cpupower frequency-set -g performance

if [[ -z "$BLOCK_DIR" ]]; then
    echo "Error: Missing block directory"
    exit 1
fi

if [[ -n "$CONFIG" ]]; then
    read -ra TEST_CONFIGS <<< "$CONFIG"
fi

if [[ -n "$NUM_WORKERS" ]]; then
    read -ra WORKERS <<< "$NUM_WORKERS"
fi

if [[ -n $FORCE ]]; then
    echo "Force flag is set, removing existing work directory if it exists"
    rm -rf "$WORK_DIR"
fi

if [[ -e $WORK_DIR ]]; then
    echo "Error: directory $WORK_DIR already exists"
    exit 1
fi

if [[ ! -d "$OUTPUT_DIR" ]]; then
  mkdir -p "$OUTPUT_DIR"
fi

# Execute serial baseline config
echo "Running serial config: $SERIAL_CONFIG"
if [[ -n "$STATE_DIR" ]]; then
  cp -r $STATE_DIR $WORK_DIR
  chmod +w -R $WORK_DIR
else
  mkdir $WORK_DIR
fi

export CORETH_PER_BLOCK_TIMING_LOG_FILE="$OUTPUT_DIR/$SERIAL_CONFIG.csv"
export CORETH_PER_BLOCK_TIMING_LOG_APPEND=true
if [[ -n "$PROFILE" ]]; then
  export CORETH_CPU_PPROF_FILE="$OUTPUT_DIR/$SERIAL_CONFIG.prof"
fi

sudo sh -c 'sync; echo 1 > /proc/sys/vm/drop_caches'
taskset -c 8-15 go run github.com/ava-labs/avalanchego/tests/reexecute/c \
  --current-state-dir=$WORK_DIR \
  --block-dir=$BLOCK_DIR \
  --start-block=$START_BLOCK \
  --end-block=$END_BLOCK \
  --config=$SERIAL_CONFIG

# Running parallel configs
for TEST_CONFIG in "${TEST_CONFIGS[@]}"; do
  for WORKER_COUNT in "${WORKERS[@]}"; do
    echo "Running test config: $TEST_CONFIG, workers: $WORKER_COUNT"
    
    rm -rf $WORK_DIR
    if [[ -n "$STATE_DIR" ]]; then
      cp -r $STATE_DIR $WORK_DIR
      chmod +w -R $WORK_DIR
    else
      mkdir $WORK_DIR
    fi

    export CORETH_PER_BLOCK_TIMING_LOG_FILE="$OUTPUT_DIR/$TEST_CONFIG-$WORKER_COUNT.csv"
    export CORETH_PER_BLOCK_TIMING_LOG_APPEND=true
    if [[ -n "$PROFILE" ]]; then
      export CORETH_CPU_PPROF_FILE="$OUTPUT_DIR/$TEST_CONFIG-$WORKER_COUNT.prof"
    fi

    sudo sh -c 'sync; echo 1 > /proc/sys/vm/drop_caches'
    taskset -c 8-15 go run github.com/ava-labs/avalanchego/tests/reexecute/c \
      --current-state-dir=$WORK_DIR \
      --block-dir=$BLOCK_DIR \
      --start-block=$START_BLOCK \
      --end-block=$END_BLOCK \
      --config=$TEST_CONFIG \
      --parallel-workers=$WORKER_COUNT

    # keep the end state of the test to create new snapshots
  done
done
