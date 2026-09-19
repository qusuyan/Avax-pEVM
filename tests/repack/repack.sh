#!/usr/bin/env bash

export GOEXPERIMENT="nojsonv2"

WORK_DIR="/tmp/avalanche-reexecute"
# Max-age windows (-lookahead-batches) to generate, one output subdirectory each.
BATCH_SIZES=("1000")
EMISSION="lookahead" # maxage (deferred txs age), maxage-all (open-block txs age too) or lookahead (original periodic barrier)
END_BLOCK="69000000"
# Repack policies.
POLICIES=("cw_lazyopen75" "sequential_fill")
WORKERS=("1" "2" "4" "6" "8" "10" "12" "14" "16")
OUTPUT_DIR="output/"

# TXLOG=true writes txlog.csv (one row per transaction: source block/index,
# block open on arrival, gas, emitted block/worker/start gas) next to ibp.csv.
# Opt-in (-t/--txlog) because a full-corpus run produces one row per source tx.
TXLOG=""
# FILLER_RATIOS (-l/--filler-ratio, a space-separated list) are passed to pack
# as -filler-ratio, one full sweep per value: replicas of the run's own input
# transactions top off force-emitted blocks, this many per stream transaction.
# Output subdirectory names are unchanged (the re-execution and analysis scripts
# parse them), so each ratio's sweep goes under its own root,
# $OUTPUT_DIR/filler-<ratio>/. Empty (the default) runs one sweep without
# fillers directly under $OUTPUT_DIR.
FILLER_RATIOS=("0.2" "0.4" "0.6" "0.8" "1.0" "1.2" "1.4" "1.6" "1.8" "2.0")

OPTIONS=$(getopt -o b:s:p:x:y:c:o:w:e:l:ft --long blocks:,snapshot:,path:,batch:,end:,policy:,output:,workers:,emission:,filler-ratio:,force,profile,txlog -- "$@")
eval set -- "$OPTIONS"
while true; do
  case "$1" in
    --blocks|-b)    BLOCK_DIR="$2";     shift 2 ;;
    --snapshot|-s)  STATE_DIR="$2";     shift 2 ;;
    --path|-p)      WORK_DIR="$2";      shift 2 ;;
    --batch|-x)     BATCH_ARG="$2";     shift 2 ;;
    --end|-y)       END_BLOCK="$2";     shift 2 ;;
    --policy|-c)    POLICIES="$2";      shift 2 ;;
    --workers|-w)   NUM_WORKERS="$2";   shift 2 ;;
    --emission|-e)  EMISSION="$2";      shift 2 ;;
    --output|-o)    OUTPUT_DIR="$2";    shift 2 ;;
    --force|-f)     FORCE=true;         shift;;
    --txlog|-t)     TXLOG=true;         shift;;
    --filler-ratio|-l) FILLER_RATIO_ARG="$2"; shift 2 ;;
    --) shift; break ;;
    *) break ;;
  esac
done

# BLOCK_DIR holds the input blocks for repacking.
if [[ -z "$BLOCK_DIR" ]]; then
    echo "Error: Missing block directory"
    exit 1
fi

if [[ -n "$POLICIES" ]]; then
    read -ra POLICIES <<< "$POLICIES"
fi

if [[ -n "$NUM_WORKERS" ]]; then
    read -ra WORKERS <<< "$NUM_WORKERS"
fi

if [[ -n "$BATCH_ARG" ]]; then
    read -ra BATCH_SIZES <<< "$BATCH_ARG"
fi

if [[ -n "$FILLER_RATIO_ARG" ]]; then
    read -ra FILLER_RATIOS <<< "$FILLER_RATIO_ARG"
fi
# One sweep per ratio; the empty string is the sweep without fillers.
SWEEP_RATIOS=("${FILLER_RATIOS[@]}")
if [[ ${#SWEEP_RATIOS[@]} -eq 0 ]]; then
    SWEEP_RATIOS=("")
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

# block_subdir generates the output subdirectory name for a given policy, worker
# count and max-age window. The historical default window (1000) and emission
# mode (maxage) add no suffix, so existing outputs and reexec_repacked.sh's
# naming keep working; other values are appended so the variants can be
# generated side by side into the same output directory.
block_subdir() {
  local policy="$1"
  local workers="$2"
  local batch="$3"
  local subdir="${policy//_/-}-$workers"
  if [[ "$EMISSION" != "lookahead" ]]; then
    subdir="$subdir-$EMISSION"
  fi
  subdir="$subdir-batch-$batch"
  echo "$subdir"
}

# Running parallel configs
for FILLER_RATIO in "${SWEEP_RATIOS[@]}"; do
  SWEEP_ROOT="$OUTPUT_DIR"
  FILLER_ARGS=()
  if [[ -n "$FILLER_RATIO" ]]; then
    SWEEP_ROOT="$OUTPUT_DIR/filler-$FILLER_RATIO"
    FILLER_ARGS=(-filler-ratio "$FILLER_RATIO")
  fi
for POLICY in "${POLICIES[@]}"; do
  for WORKER_COUNT in "${WORKERS[@]}"; do
    for BATCH_SIZE in "${BATCH_SIZES[@]}"; do
      OUTPUT_SUBDIR="$SWEEP_ROOT/$(block_subdir "$POLICY" "$WORKER_COUNT" "$BATCH_SIZE")"
      echo "Generating blocks: $OUTPUT_SUBDIR"

      if [[ -d "$OUTPUT_SUBDIR" ]]; then
        echo "Skipping: $OUTPUT_SUBDIR already exists"
        continue
      fi
      # pack's CSV and summary writers do not create parents (the block writer
      # happens to), so make the run directory, including a new filler root.
      mkdir -p "$OUTPUT_SUBDIR"

      rm -rf $WORK_DIR
      if [[ -n "$STATE_DIR" ]]; then
        cp -r $STATE_DIR $WORK_DIR
        chmod +w -R $WORK_DIR
      else
        mkdir $WORK_DIR
      fi

      TXLOG_ARGS=()
      if [[ -n $TXLOG ]]; then
        TXLOG_ARGS=(-txlog-file "$OUTPUT_SUBDIR/txlog.csv")
      fi

      go run ./tests/repack/pack \
          -block-dir $BLOCK_DIR \
          -current-state-dir $WORK_DIR \
          -policy $POLICY \
          -workers $WORKER_COUNT \
          -gas-limit 20000000 \
          -end-block $END_BLOCK \
          -lookahead-batches $BATCH_SIZE \
          -emission $EMISSION \
          -repacked-block-dir $OUTPUT_SUBDIR \
          -summary-file $OUTPUT_SUBDIR/summary.json \
          -ibp-file $OUTPUT_SUBDIR/ibp.csv \
          "${TXLOG_ARGS[@]}" \
          "${FILLER_ARGS[@]}"

    done
  done
done
done
