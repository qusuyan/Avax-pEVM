#!/usr/bin/env bash

WORK_DIR="/tmp/avalanche-reexecute"
START_BLOCK="67000001"
END_BLOCK="69000000"
TEST_CONFIGS=("firewood")

OPTIONS=$(getopt -o b:s:p:o:e:c: --long blocks:,snapshot:,path:,start:,end:,config:, -- "$@")
eval set -- "$OPTIONS"
while true; do
  case "$1" in
    --blocks|-b)    BLOCK_DIR="$2";     shift 2 ;;
    --snapshot|-s)  STATE_DIR="$2";     shift 2 ;;
    --path|-p)      WORK_DIR="$2";     shift 2 ;;
    --start|-o)     START_BLOCK="$2";   shift 2 ;;
    --end|-e)       END_BLOCK="$2";     shift 2 ;;
    --config|-c)    CONFIG="$2";        shift 2 ;;
    --) shift; break ;;
    *) break ;;
  esac
done

if [[ -z "$BLOCK_DIR" ]]; then
    echo "Error: Missing block directory"
    exit 1
fi

if [[ -n "$CONFIG" ]]; then
    TEST_CONFIGS=("$CONFIG")
fi

if [[ -e $WORK_DIR ]]; then
    echo "Error: directory $WORK_DIR already exists"
    exit 1
fi

for TEST_CONFIG in "${TEST_CONFIGS[@]}"; do
  echo "Running test config: $TEST_CONFIG"
  if [[ -n "$STATE_DIR" ]]; then
    cp -r $STATE_DIR $WORK_DIR
  else
    mkdir $WORK_DIR
  fi

  echo "go run github.com/ava-labs/avalanchego/tests/reexecute/c \
    --current-state-dir=$WORK_DIR \
    --block-dir=$BLOCK_DIR \
    --start-block=$START_BLOCK \
    --end-block=$END_BLOCK \
    --config=$TEST_CONFIG"

  rm -rf $WORK_DIR
done