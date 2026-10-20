// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package reexecute

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/libevm/rlp"
)

func TestDAGKeyLayout(t *testing.T) {
	key := DAGKey(42)
	require.Len(t, key, 4+8)
	require.True(t, bytes.HasPrefix(key, []byte("dag/")))
	require.Equal(t, []byte{0, 0, 0, 0, 0, 0, 0, 42}, key[4:])
	// Distinct from both the block key and the schedule key of the same height,
	// and sorted after any realistic block key so bounded block iteration never
	// reaches it.
	require.NotEqual(t, BlockKey(42), key)
	require.NotEqual(t, ScheduleKey(42), key)
	require.Equal(t, 1, bytes.Compare(key, BlockKey(1<<56-1)))
}

func TestDependencyDAGEncodeDecodeRoundTrip(t *testing.T) {
	tests := []struct {
		name string
		dag  *blockexecutor.DependencyDAG
	}{
		{name: "empty", dag: &blockexecutor.DependencyDAG{}},
		{name: "independent", dag: &blockexecutor.DependencyDAG{Preds: [][]uint32{nil, nil, nil}}},
		{name: "full edges", dag: &blockexecutor.DependencyDAG{Preds: [][]uint32{nil, {0}, {0, 1}, {0, 1, 2}, nil, {3}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw, err := EncodeDependencyDAG(tt.dag)
			require.NoError(t, err)
			require.Equal(t, DAGEncodingVersion, raw[0])
			got, err := DecodeDependencyDAG(raw)
			require.NoError(t, err)
			// RLP turns nil inner slices into empty ones; compare shape, not nil-ness.
			require.Equal(t, tt.dag.TxCount(), got.TxCount())
			for b := range tt.dag.Preds {
				require.Len(t, got.Preds[b], len(tt.dag.Preds[b]), "tx %d", b)
				if len(tt.dag.Preds[b]) > 0 {
					require.Equal(t, tt.dag.Preds[b], got.Preds[b], "tx %d", b)
				}
			}
			require.Equal(t, tt.dag.EdgeCount(), got.EdgeCount())
			require.Equal(t, tt.dag.LongestPath(), got.LongestPath())
		})
	}
}

func TestEncodeDependencyDAGRejectsMalformed(t *testing.T) {
	_, err := EncodeDependencyDAG(nil)
	require.ErrorContains(t, err, "nil dependency DAG")
	_, err = EncodeDependencyDAG(&blockexecutor.DependencyDAG{Preds: [][]uint32{{0}}})
	require.ErrorContains(t, err, "tx 0: predecessor 0 is not a lower index")
	_, err = EncodeDependencyDAG(&blockexecutor.DependencyDAG{Preds: [][]uint32{nil, nil, {1, 0}}})
	require.ErrorContains(t, err, "not strictly increasing")
}

func TestDecodeDependencyDAGRejections(t *testing.T) {
	_, err := DecodeDependencyDAG(nil)
	require.ErrorContains(t, err, "empty dependency DAG payload")

	good, err := EncodeDependencyDAG(&blockexecutor.DependencyDAG{Preds: [][]uint32{nil, {0}}})
	require.NoError(t, err)
	bad := append([]byte{0x02}, good[1:]...)
	_, err = DecodeDependencyDAG(bad)
	require.ErrorContains(t, err, "unsupported dependency DAG encoding version 0x02")

	_, err = DecodeDependencyDAG([]byte{DAGEncodingVersion, 0xff, 0x00})
	require.ErrorContains(t, err, "decode dependency DAG")

	// Well-formed RLP whose graph breaks the invariants: a forward edge, then an
	// unsorted list, then a duplicate. The encoder refuses these, so build the
	// bytes by hand.
	for _, preds := range [][][]uint32{
		{{1}, nil},
		{nil, nil, {1, 0}},
		{nil, nil, {0, 0}},
	} {
		body, err := rlp.EncodeToBytes(preds)
		require.NoError(t, err)
		_, err = DecodeDependencyDAG(append([]byte{DAGEncodingVersion}, body...))
		require.Error(t, err, "preds %v", preds)
		require.ErrorContains(t, err, "decode dependency DAG: tx")
	}
}
