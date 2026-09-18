#!/usr/bin/env bash

export GOEXPERIMENT="nojsonv2"

WORK_DIR="/tmp/avalanche-reexecute"
START_BLOCK="67000001"
END_BLOCK="69000000"
SERIAL_CONFIG="firewood+serial"
# Repacked-block configs, DeltaTxnState only.
TEST_CONFIGS=(
  # "firewood+parallel-sequential-validate-delta"
  # "firewood+parallel-block-stm-delta"
  "firewood+parallel-deterministic-block-stm-delta"
  "firewood+parallel-deterministic-delta"
  "firewood+parallel-deterministic-prebuilt-delta"
)
WORKERS=("16")
BATCH_SIZES=("50" "100" "200" "500" "1000")
OUTPUT_DIR="output/performance/"

# block_subdir_for_config selects the repacked-block subdirectory for a config
# and worker count: the prebuilt-schedule and deterministic-delta executors
# replay the cross-worker repacked blocks, every other config replays the
# sequential-fill blocks.
block_subdir_for_config() {
  local config="$1"
  local workers="$2"
  local batch="$3"
  case "$config" in
    *deterministic-prebuilt*)           subdir="cw-lazyopen75-$workers" ;;
    *deterministic-delta*)              subdir="cw-lazyopen75-$workers" ;;
    *deterministic-block-stm-delta*)    subdir="cw-lazyopen75-$workers" ;;
    *)                                  subdir="sequential-fill-$workers" ;;
  esac
  if [[ -n "$batch" ]]; then
    subdir="$subdir-batch-$batch"
  fi
  echo "$subdir"
}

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

# BLOCK_DIR is a parent directory holding the per-layout repacked block
# directories (e.g. sequential-fill-<workers>/ and cross-worker-<workers>/).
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

touch $OUTPUT_DIR/test

for BATCH_SIZE in "${BATCH_SIZES[@]}"; do
  # Execute serial baseline config against the sequential-fill-1 repacked blocks.
  SERIAL_BLOCK_DIR="$BLOCK_DIR/sequential-fill-1-batch-$BATCH_SIZE"
  if [[ ! -d "$SERIAL_BLOCK_DIR" ]]; then
    echo "Skipping serial config: block directory $SERIAL_BLOCK_DIR does not exist"
  else
    echo "Running serial config: $SERIAL_CONFIG, batch size: $BATCH_SIZE (blocks: $SERIAL_BLOCK_DIR)"
    if [[ -n "$STATE_DIR" ]]; then
      cp -r $STATE_DIR $WORK_DIR
      chmod +w -R $WORK_DIR
    else
      mkdir $WORK_DIR
    fi

    export CORETH_PER_BLOCK_TIMING_LOG_FILE="$OUTPUT_DIR/$SERIAL_CONFIG-batch-$BATCH_SIZE.csv"
    export CORETH_PER_BLOCK_TIMING_LOG_APPEND=true
    if [[ -n "$PROFILE" ]]; then
      export CORETH_CPU_PPROF_FILE="$OUTPUT_DIR/$SERIAL_CONFIG-batch-$BATCH_SIZE.prof"
    fi

    sudo sh -c 'sync; echo 1 > /proc/sys/vm/drop_caches'
    taskset -c 0-15 go run github.com/ava-labs/avalanchego/tests/reexecute/c \
      --current-state-dir=$WORK_DIR \
      --block-dir=$SERIAL_BLOCK_DIR \
      --start-block=$START_BLOCK \
      --end-block=$END_BLOCK \
      --config=$SERIAL_CONFIG \
      --repacked
  fi

  # Running parallel configs
  for TEST_CONFIG in "${TEST_CONFIGS[@]}"; do
    for WORKER_COUNT in "${WORKERS[@]}"; do
      BLOCK_SUBDIR="$BLOCK_DIR/$(block_subdir_for_config "$TEST_CONFIG" "$WORKER_COUNT" "$BATCH_SIZE")"
      echo "Running test config: $TEST_CONFIG, workers: $WORKER_COUNT, batch size: $BATCH_SIZE (blocks: $BLOCK_SUBDIR)"

      if [[ ! -d "$BLOCK_SUBDIR" ]]; then
        echo "Skipping: block directory $BLOCK_SUBDIR does not exist"
        continue
      fi

      rm -rf $WORK_DIR
      if [[ -n "$STATE_DIR" ]]; then
        cp -r $STATE_DIR $WORK_DIR
        chmod +w -R $WORK_DIR
      else
        mkdir $WORK_DIR
      fi

      export CORETH_PER_BLOCK_TIMING_LOG_FILE="$OUTPUT_DIR/$TEST_CONFIG-$WORKER_COUNT-batch-$BATCH_SIZE.csv"
      export CORETH_PER_BLOCK_TIMING_LOG_APPEND=true
      if [[ -n "$PROFILE" ]]; then
        export CORETH_CPU_PPROF_FILE="$OUTPUT_DIR/$TEST_CONFIG-$WORKER_COUNT-batch-$BATCH_SIZE.prof"
      fi

      sudo sh -c 'sync; echo 1 > /proc/sys/vm/drop_caches'
      taskset -c 0-15 go run github.com/ava-labs/avalanchego/tests/reexecute/c \
        --current-state-dir=$WORK_DIR \
        --block-dir=$BLOCK_SUBDIR \
        --start-block=$START_BLOCK \
        --end-block=$END_BLOCK \
        --config=$TEST_CONFIG \
        --parallel-workers=$WORKER_COUNT \
        --repacked

      # keep the end state of the test to create new snapshots
    done
  done
done
