#!/usr/bin/env bash

WORK_DIR="/tmp/avalanche-reexecute"
BATCH_SIZE="1000"
EMISSION="maxage" # maxage (deferred txs age), maxage-all (open-block txs age too) or lookahead (original periodic barrier)
END_BLOCK="69000000"
# Repack policies.
POLICIES=("sequential_fill" "cw_lazyopen75")
WORKERS=("1" "2" "4" "6" "8" "10" "12" "14" "16")
OUTPUT_DIR="output/"

OPTIONS=$(getopt -o b:s:p:x:y:c:o:w:e:f --long blocks:,snapshot:,path:,batch:,end:,policy:,output:,workers:,emission:,force,profile, -- "$@")
eval set -- "$OPTIONS"
while true; do
  case "$1" in
    --blocks|-b)    BLOCK_DIR="$2";     shift 2 ;;
    --snapshot|-s)  STATE_DIR="$2";     shift 2 ;;
    --path|-p)      WORK_DIR="$2";      shift 2 ;;
    --batch|-x)     BATCH_SIZE="$2";   shift 2 ;;
    --end|-y)       END_BLOCK="$2";     shift 2 ;;
    --policy|-c)    POLICIES="$2";      shift 2 ;;
    --workers|-w)   NUM_WORKERS="$2";   shift 2 ;;
    --emission|-e)  EMISSION="$2";      shift 2 ;;
    --output|-o)    OUTPUT_DIR="$2";    shift 2 ;;
    --force|-f)     FORCE=true;         shift;;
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

# block_subdir generates the output subdirectory name for a given policy and
# worker count; a non-default emission mode is appended so the variants can be
# generated side by side into the same output directory.
block_subdir() {
  local policy="$1"
  local workers="$2"
  local subdir="${policy//_/-}-$workers"
  if [[ "$EMISSION" != "maxage" ]]; then
    subdir="$subdir-$EMISSION"
  fi
  echo "$subdir"
}

# Running parallel configs
for POLICY in "${POLICIES[@]}"; do
  for WORKER_COUNT in "${WORKERS[@]}"; do
    OUTPUT_SUBDIR="$OUTPUT_DIR/$(block_subdir "$POLICY" "$WORKER_COUNT")"
    echo "Generating blocks: $OUTPUT_SUBDIR"

    if [[ -d "$OUTPUT_SUBDIR" ]]; then
      echo "Skipping: $OUTPUT_SUBDIR already exists"
      continue
    fi

    rm -rf $WORK_DIR
    if [[ -n "$STATE_DIR" ]]; then
      cp -r $STATE_DIR $WORK_DIR
      chmod +w -R $WORK_DIR
    else
      mkdir $WORK_DIR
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
        -ibp-file $OUTPUT_SUBDIR/ibp.csv

  done
done
