// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package blockexecutor

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDependencyDAGValidate(t *testing.T) {
	tests := []struct {
		name    string
		dag     *DependencyDAG
		wantErr string
	}{
		{name: "nil", dag: nil, wantErr: "nil dependency DAG"},
		{name: "empty", dag: &DependencyDAG{}},
		{name: "no edges", dag: &DependencyDAG{Preds: [][]uint32{nil, {}, nil}}},
		{name: "chain", dag: &DependencyDAG{Preds: [][]uint32{nil, {0}, {1}}}},
		{name: "dense edges", dag: &DependencyDAG{Preds: [][]uint32{nil, {0}, {0, 1}, {0, 1, 2}}}},
		{name: "self edge", dag: &DependencyDAG{Preds: [][]uint32{nil, {1}}}, wantErr: "tx 1: predecessor 1 is not a lower index"},
		{name: "forward edge", dag: &DependencyDAG{Preds: [][]uint32{{1}, nil}}, wantErr: "tx 0: predecessor 1 is not a lower index"},
		{name: "duplicate", dag: &DependencyDAG{Preds: [][]uint32{nil, nil, {0, 0}}}, wantErr: "tx 2: predecessors not strictly increasing at position 1 (0 then 0)"},
		{name: "unsorted", dag: &DependencyDAG{Preds: [][]uint32{nil, nil, {1, 0}}}, wantErr: "tx 2: predecessors not strictly increasing at position 1 (1 then 0)"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.dag.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tt.wantErr)
		})
	}
}

func TestDependencyDAGValidateForBlock(t *testing.T) {
	dag := &DependencyDAG{Preds: [][]uint32{nil, {0}}}
	require.NoError(t, dag.ValidateForBlock(2))
	require.EqualError(t, dag.ValidateForBlock(3), "dependency DAG has 2 transactions, block has 3")
	require.EqualError(t, dag.ValidateForBlock(1), "dependency DAG has 2 transactions, block has 1")
	// Structural errors win over the count mismatch so the message names the
	// malformed entry.
	bad := &DependencyDAG{Preds: [][]uint32{{0}}}
	require.EqualError(t, bad.ValidateForBlock(5), "tx 0: predecessor 0 is not a lower index")
	var nilDAG *DependencyDAG
	require.EqualError(t, nilDAG.ValidateForBlock(0), "nil dependency DAG")
}

func TestDependencyDAGStats(t *testing.T) {
	tests := []struct {
		name        string
		dag         *DependencyDAG
		txCount     int
		edges       int
		maxInDegree int
		longestPath int
	}{
		{name: "nil", dag: nil},
		{name: "empty", dag: &DependencyDAG{}},
		{name: "independent", dag: &DependencyDAG{Preds: [][]uint32{nil, nil, nil}}, txCount: 3, longestPath: 1},
		{name: "chain", dag: &DependencyDAG{Preds: [][]uint32{nil, {0}, {1}, {2}}}, txCount: 4, edges: 3, maxInDegree: 1, longestPath: 4},
		{
			// 0 -> 1, 0 -> 2, {1,2} -> 3: longest is 0-1-3 or 0-2-3 (3 nodes).
			name: "diamond", dag: &DependencyDAG{Preds: [][]uint32{nil, {0}, {0}, {1, 2}}},
			txCount: 4, edges: 4, maxInDegree: 2, longestPath: 3,
		},
		{
			// Dense chain: transitive edges change the counts but not the path.
			name: "dense chain", dag: &DependencyDAG{Preds: [][]uint32{nil, {0}, {0, 1}, {0, 1, 2}}},
			txCount: 4, edges: 6, maxInDegree: 3, longestPath: 4,
		},
		{
			// 1 depends on 0; 3 depends on 2 only; 4 depends on 0 only. Longest is 2.
			name: "two components", dag: &DependencyDAG{Preds: [][]uint32{nil, {0}, nil, {2}, {0}}},
			txCount: 5, edges: 3, maxInDegree: 1, longestPath: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.txCount, tt.dag.TxCount())
			require.Equal(t, tt.edges, tt.dag.EdgeCount())
			require.Equal(t, tt.maxInDegree, tt.dag.MaxInDegree())
			require.Equal(t, tt.longestPath, tt.dag.LongestPath())
		})
	}
}
