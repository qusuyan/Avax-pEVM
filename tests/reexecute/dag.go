// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package reexecute

import (
	"fmt"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/libevm/rlp"
)

// dagKeyPrefix is the LevelDB key prefix for the per-block dependency DAG
// the repack builder emits on demand (pack -emit-dag). The DAG lives at
// DAGKey(height) in the same LevelDB as the block at BlockKey(height) and
// the schedule at ScheduleKey(height); none of the keyspaces collide.
//
// Layout note: as for schedule keys, every DAG key starts with 'd','a','g','/'
// (0x64 0x61 0x67 0x2f), which sorts after every realistic block key (first
// byte 0x00 for heights < 2^56), so a block iterator bounded by endBlock
// never reaches one.
var dagKeyPrefix = []byte("dag/")

// DAGKey returns the LevelDB key under which the dependency DAG for the
// block at the given height is stored. Used by both the writer
// (tests/repack/blockdb.go) and the reader (CreateBlockChanFromLevelDB).
func DAGKey(height uint64) []byte {
	out := make([]byte, 0, len(dagKeyPrefix)+8)
	out = append(out, dagKeyPrefix...)
	out = append(out, encodeUint64BigEndian(height)...)
	return out
}

// DAGEncodingVersion is the leading byte of every persisted DAG payload, so a
// future format change can ride on the same key space without a migration.
const DAGEncodingVersion byte = 0x01

// EncodeDependencyDAG serializes a blockexecutor.DependencyDAG to bytes
// suitable for storage at DAGKey(height): a leading version byte
// (DAGEncodingVersion) followed by the RLP encoding of Preds ([][]uint32).
// The DAG must pass Validate; a malformed one is refused rather than stored.
func EncodeDependencyDAG(dag *blockexecutor.DependencyDAG) ([]byte, error) {
	if err := dag.Validate(); err != nil {
		return nil, err
	}
	body, err := rlp.EncodeToBytes(dag.Preds)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, 1+len(body))
	out = append(out, DAGEncodingVersion)
	out = append(out, body...)
	return out, nil
}

// DecodeDependencyDAG reverses EncodeDependencyDAG. It rejects an unknown
// version byte and any payload whose graph fails Validate (a predecessor
// that is not a lower index, or an unsorted or duplicated predecessor list).
// The node count is not checked here, since the decoder does not know the
// block; the consumer calls ValidateForBlock with the block's tx count.
func DecodeDependencyDAG(raw []byte) (*blockexecutor.DependencyDAG, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("empty dependency DAG payload")
	}
	if raw[0] != DAGEncodingVersion {
		return nil, fmt.Errorf("unsupported dependency DAG encoding version 0x%02x", raw[0])
	}
	var preds [][]uint32
	if err := rlp.DecodeBytes(raw[1:], &preds); err != nil {
		return nil, fmt.Errorf("decode dependency DAG: %w", err)
	}
	dag := &blockexecutor.DependencyDAG{Preds: preds}
	if err := dag.Validate(); err != nil {
		return nil, fmt.Errorf("decode dependency DAG: %w", err)
	}
	return dag, nil
}
