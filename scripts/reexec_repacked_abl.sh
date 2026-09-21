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
BATCH_SIZES=("1000")
EMISSION="lookahead" # emission mode the blocks were repacked with (repack.sh -e); names the block subdirectory
OUTPUT_DIR="output/performance/"

# FILLER_PS (-l/--filler-p, a space-separated list) and FILLER_CONTROL
# (-m/--filler-control, "ratio" or "count") select the repack.sh filler sweeps
# to replay, one full sweep per value. repack.sh writes each value's blocks
# under its own root, $BLOCK_DIR/filler-<control>-<p>/, with unchanged
# subdirectory names; the results mirror that, going under
# $OUTPUT_DIR/filler-<control>-<p>/ with unchanged file names (the analysis
# scripts parse them). An empty list (-l "") replays the blocks without fillers
# directly under $BLOCK_DIR. The defaults match repack.sh.
FILLER_PS=("0.2" "0.4" "0.6" "0.8" "1.0" "1.2" "1.4" "1.6" "1.8" "2.0")
FILLER_CONTROL="ratio"

# block_subdir_for_config selects the repacked-block subdirectory for a config
# and worker count: the deterministic executors (prebuilt-schedule, delta and
# block-stm-delta) replay the cross-worker repacked blocks, every other config
# replays the sequential-fill blocks. The name follows repack.sh's block_subdir.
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
  if [[ "$EMISSION" != "lookahead" ]]; then
    subdir="$subdir-$EMISSION"
  fi
  if [[ -n "$batch" ]]; then
    subdir="$subdir-batch-$batch"
  fi
  echo "$subdir"
}

OPTIONS=$(getopt -o b:s:p:x:y:c:o:w:e:l:m:f --long blocks:,snapshot:,path:,start:,end:,config:,output:,workers:,batch:,emission:,filler-p:,filler-control:,force,profile -- "$@")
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
    --batch)        BATCH_ARG="$2";     shift 2 ;;
    --emission|-e)  EMISSION="$2";      shift 2 ;;
    --filler-p|-l)  FILLER_P_ARG="$2"; FILLER_P_SET=true; shift 2 ;;
    --filler-control|-m) FILLER_CONTROL="$2"; shift 2 ;;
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

# BLOCK_DIR is repack.sh's output directory: it holds the per-filler-p roots
# (filler-<control>-<p>/), each holding the per-layout repacked block
# directories (e.g. sequential-fill-<workers>-batch-<batch>/ and
# cw-lazyopen75-<workers>-batch-<batch>/).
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

if [[ -n "$BATCH_ARG" ]]; then
    read -ra BATCH_SIZES <<< "$BATCH_ARG"
fi

if [[ -n "$FILLER_P_SET" ]]; then
    read -ra FILLER_PS <<< "$FILLER_P_ARG"
fi
case "$FILLER_CONTROL" in
  ratio|count) ;;
  *) echo "Error: --filler-control must be ratio or count, got '$FILLER_CONTROL'"; exit 1 ;;
esac
# One sweep per p; the empty string is the sweep without fillers.
SWEEP_PS=("${FILLER_PS[@]}")
if [[ ${#SWEEP_PS[@]} -eq 0 ]]; then
    SWEEP_PS=("")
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

for FILLER_P in "${SWEEP_PS[@]}"; do
  SWEEP_BLOCK_DIR="$BLOCK_DIR"
  SWEEP_OUTPUT_DIR="$OUTPUT_DIR"
  if [[ -n "$FILLER_P" ]]; then
    SWEEP_BLOCK_DIR="$BLOCK_DIR/filler-$FILLER_CONTROL-$FILLER_P"
    SWEEP_OUTPUT_DIR="$OUTPUT_DIR/filler-$FILLER_CONTROL-$FILLER_P"
  fi
  echo "Filler sweep: ${FILLER_P:-none} (blocks: $SWEEP_BLOCK_DIR)"
  if [[ ! -d "$SWEEP_BLOCK_DIR" ]]; then
    echo "Skipping: block directory $SWEEP_BLOCK_DIR does not exist"
    continue
  fi
  mkdir -p "$SWEEP_OUTPUT_DIR"

  for BATCH_SIZE in "${BATCH_SIZES[@]}"; do
    # Execute serial baseline config against the sequential-fill-1 repacked blocks.
    SERIAL_BLOCK_DIR="$SWEEP_BLOCK_DIR/$(block_subdir_for_config "$SERIAL_CONFIG" 1 "$BATCH_SIZE")"
    if [[ ! -d "$SERIAL_BLOCK_DIR" ]]; then
      echo "Skipping serial config: block directory $SERIAL_BLOCK_DIR does not exist"
    else
      echo "Running serial config: $SERIAL_CONFIG, batch size: $BATCH_SIZE (blocks: $SERIAL_BLOCK_DIR)"
      # Earlier iterations leave their end state behind.
      rm -rf $WORK_DIR
      if [[ -n "$STATE_DIR" ]]; then
        cp -r $STATE_DIR $WORK_DIR
        chmod +w -R $WORK_DIR
      else
        mkdir $WORK_DIR
      fi

      export CORETH_PER_BLOCK_TIMING_LOG_FILE="$SWEEP_OUTPUT_DIR/$SERIAL_CONFIG-batch-$BATCH_SIZE.csv"
      export CORETH_PER_BLOCK_TIMING_LOG_APPEND=true
      if [[ -n "$PROFILE" ]]; then
        export CORETH_CPU_PPROF_FILE="$SWEEP_OUTPUT_DIR/$SERIAL_CONFIG-batch-$BATCH_SIZE.prof"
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
        BLOCK_SUBDIR="$SWEEP_BLOCK_DIR/$(block_subdir_for_config "$TEST_CONFIG" "$WORKER_COUNT" "$BATCH_SIZE")"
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

        export CORETH_PER_BLOCK_TIMING_LOG_FILE="$SWEEP_OUTPUT_DIR/$TEST_CONFIG-$WORKER_COUNT-batch-$BATCH_SIZE.csv"
        export CORETH_PER_BLOCK_TIMING_LOG_APPEND=true
        if [[ -n "$PROFILE" ]]; then
          export CORETH_CPU_PPROF_FILE="$SWEEP_OUTPUT_DIR/$TEST_CONFIG-$WORKER_COUNT-batch-$BATCH_SIZE.prof"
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
done
