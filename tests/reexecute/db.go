// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package reexecute

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/ava-labs/avalanchego/database"
	"github.com/ava-labs/avalanchego/database/leveldb"
	"github.com/ava-labs/avalanchego/tests"
	"github.com/ava-labs/avalanchego/utils/logging"
)

// BlockResult represents the result of reading a block from the database.
// It contains either the block data and height, the (optional) schedule
// bytes stored alongside the block at ScheduleKey(height), the (optional)
// dependency DAG bytes stored at DAGKey(height), or an error if the read
// failed.
//
// ScheduleBytes is nil whenever the source LevelDB has no schedule entry
// for the given height — that is, the block was produced by a policy that
// does not emit a schedule (e.g., SequentialFillPolicy) or by a producer
// that pre-dates the schedule storage layer. DAGBytes is likewise nil when
// no DAG was stored: the repack builder only emits one on demand (pack
// -emit-dag). Consumers that don't care about either may ignore the fields
// entirely; DecodeSchedule / DecodeDependencyDAG decode them.
type BlockResult struct {
	BlockBytes    []byte
	ScheduleBytes []byte
	DAGBytes      []byte
	Height        uint64
	Err           error
}

// CreateBlockChanFromLevelDB creates a channel that streams blocks from a LevelDB database.
// It opens the database at sourceDir and iterates through blocks from startBlock to endBlock (inclusive).
// Blocks are read sequentially and sent to the returned channel as BlockResult values.
//
// For each block, the function also fetches the schedule stored at
// ScheduleKey(height) and the dependency DAG stored at DAGKey(height) on
// the same LevelDB handle and emits them as BlockResult.ScheduleBytes /
// DAGBytes. A missing entry (`database.ErrNotFound`) is treated as the
// absence of one and reported as nil — not an error — so block producers
// that emit neither remain supported. Any other Get error stops the stream.
//
// Any validation errors or iteration errors are sent as BlockResult with Err set, then the channel is closed.
func CreateBlockChanFromLevelDB(tc tests.TestContext, sourceDir string, startBlock, endBlock uint64, chanSize int) (<-chan BlockResult, error) {
	r := require.New(tc)
	ch := make(chan BlockResult, chanSize)

	// Open the source read-only: this is a pure block reader, and a read-write
	// open mutates the directory (manifest/journal rewrites, compaction) on
	// every run and can truncate it via RecoverFile after an interrupted run.
	db, err := leveldb.New(sourceDir, []byte(`{"readOnly":true}`), logging.NoLog{}, prometheus.NewRegistry())
	if err != nil {
		return nil, fmt.Errorf("failed to create leveldb database from %q: %w", sourceDir, err)
	}
	tc.DeferCleanup(func() {
		r.NoError(db.Close())
	})

	go func() {
		defer close(ch)

		// Iteration is bounded by `currentHeight > endBlock` (below). Block
		// keys are 8 raw big-endian bytes; schedule and DAG keys live in this
		// same DB but start with "sch/" (0x73 0x63 0x68 0x2f) / "dag/" (0x64
		// 0x61 0x67 0x2f), which sort after every realistic block key (first
		// byte 0x00 for heights < 2^56), so a bounded iteration never reaches
		// them. An unbounded callsite would surface one as an "expected key
		// length 8" error below — current callers always supply a finite
		// endBlock.
		iter := db.NewIteratorWithStart(BlockKey(startBlock))
		defer iter.Release()

		currentHeight := startBlock

		for iter.Next() {
			key := iter.Key()
			if len(key) != database.Uint64Size {
				ch <- BlockResult{
					BlockBytes: nil,
					Err:        fmt.Errorf("expected key length %d while looking for block at height %d, got %d", database.Uint64Size, currentHeight, len(key)),
				}
				return
			}
			height := binary.BigEndian.Uint64(key)
			if height != currentHeight {
				ch <- BlockResult{
					BlockBytes: nil,
					Err:        fmt.Errorf("expected next height %d, got %d", currentHeight, height),
				}
				return
			}
			blockBytes := iter.Value()
			scheduleBytes, err := getOptional(db, ScheduleKey(height))
			if err != nil {
				ch <- BlockResult{
					Height: height,
					Err:    fmt.Errorf("failed to read schedule at height %d: %w", height, err),
				}
				return
			}
			dagBytes, err := getOptional(db, DAGKey(height))
			if err != nil {
				ch <- BlockResult{
					Height: height,
					Err:    fmt.Errorf("failed to read dependency DAG at height %d: %w", height, err),
				}
				return
			}
			ch <- BlockResult{
				BlockBytes:    blockBytes,
				ScheduleBytes: scheduleBytes,
				DAGBytes:      dagBytes,
				Height:        height,
			}
			currentHeight++
			if currentHeight > endBlock {
				break
			}
		}
		if iter.Error() != nil {
			ch <- BlockResult{
				BlockBytes: nil,
				Err:        fmt.Errorf("failed to iterate over blocks at height %d: %w", currentHeight, iter.Error()),
			}
			return
		}
	}()

	return ch, nil
}

// BlockKey converts a block height to its corresponding database key.
func BlockKey(height uint64) []byte {
	return binary.BigEndian.AppendUint64(nil, height)
}

// getOptional returns the value stored under key, or nil (and no error) when
// the key is absent. Any other error is returned as-is.
func getOptional(db database.Database, key []byte) ([]byte, error) {
	value, err := db.Get(key)
	switch {
	case err == nil:
		return value, nil
	case errors.Is(err, database.ErrNotFound):
		return nil, nil
	default:
		return nil, err
	}
}
