package repack

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/avalanchego/tests"
	"github.com/ava-labs/avalanchego/tests/reexecute"
	"github.com/ava-labs/avalanchego/utils/logging"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/rlp"
)

func keys(ks ...string) AccessSet {
	out := make(AccessSet, len(ks))
	for _, k := range ks {
		out[k] = struct{}{}
	}
	return out
}

func packedWithMetadata(metas ...TxMetadata) []PackedTx {
	txs := make([]PackedTx, len(metas))
	for i, m := range metas {
		txs[i] = PackedTx{Candidate: Candidate{Tx: newTestTx(uint64(i)), Metadata: m, Sequence: uint64(i)}}
	}
	return txs
}

func TestBuildDependencyDAG(t *testing.T) {
	tests := []struct {
		name  string
		txs   []PackedTx
		preds [][]uint32
	}{
		{name: "empty block", txs: nil, preds: [][]uint32{}},
		{
			name:  "RAW edge",
			txs:   packedWithMetadata(TxMetadata{WriteSet: keys("x")}, TxMetadata{ReadSet: keys("x")}),
			preds: [][]uint32{nil, {0}},
		},
		{
			name:  "WAR is not an edge",
			txs:   packedWithMetadata(TxMetadata{ReadSet: keys("x")}, TxMetadata{WriteSet: keys("x")}),
			preds: [][]uint32{nil, nil},
		},
		{
			name:  "WAW is not an edge",
			txs:   packedWithMetadata(TxMetadata{WriteSet: keys("x")}, TxMetadata{WriteSet: keys("x")}),
			preds: [][]uint32{nil, nil},
		},
		{
			name: "only the last absolute writer gets an edge",
			txs: packedWithMetadata(
				TxMetadata{WriteSet: keys("x")},
				TxMetadata{WriteSet: keys("x")},
				TxMetadata{ReadSet: keys("x")},
			),
			preds: [][]uint32{nil, nil, {1}},
		},
		{
			name: "every delta writer gets an edge",
			txs: packedWithMetadata(
				TxMetadata{CommWriteSet: keys("bal")},
				TxMetadata{CommWriteSet: keys("bal")},
				TxMetadata{ReadSet: keys("bal")},
			),
			preds: [][]uint32{nil, nil, {0, 1}},
		},
		{
			name: "last absolute writer plus the deltas after it",
			txs: packedWithMetadata(
				TxMetadata{CommWriteSet: keys("bal")},
				TxMetadata{WriteSet: keys("bal")},
				TxMetadata{CommWriteSet: keys("bal")},
				TxMetadata{WriteSet: keys("bal")},
				TxMetadata{CommWriteSet: keys("bal")},
				TxMetadata{CommWriteSet: keys("bal")},
				TxMetadata{ReadSet: keys("bal")},
			),
			preds: [][]uint32{nil, nil, nil, nil, nil, nil, {3, 4, 5}},
		},
		{
			name: "an older deeper writer is not a predecessor",
			// tx0 W y; tx1 R y W x; tx2 W x; tx3 R x: tx3 reads tx2's x only.
			txs: packedWithMetadata(
				TxMetadata{WriteSet: keys("y")},
				TxMetadata{ReadSet: keys("y"), WriteSet: keys("x")},
				TxMetadata{WriteSet: keys("x")},
				TxMetadata{ReadSet: keys("x")},
			),
			preds: [][]uint32{nil, {0}, nil, {2}},
		},
		{
			name: "one edge per writer even across several keys",
			txs: packedWithMetadata(
				TxMetadata{WriteSet: keys("x", "y"), CommWriteSet: keys("bal")},
				TxMetadata{ReadSet: keys("x", "y", "bal")},
			),
			preds: [][]uint32{nil, {0}},
		},
		{
			name: "key in both write sets is one writer",
			txs: packedWithMetadata(
				TxMetadata{CommWriteSet: keys("bal")},
				TxMetadata{WriteSet: keys("bal"), CommWriteSet: keys("bal")},
				TxMetadata{ReadSet: keys("bal")},
			),
			preds: [][]uint32{nil, nil, {1}},
		},
		{
			name:  "read-your-own-write is not a self edge",
			txs:   packedWithMetadata(TxMetadata{ReadSet: keys("x"), WriteSet: keys("x")}, TxMetadata{ReadSet: keys("x"), WriteSet: keys("x")}),
			preds: [][]uint32{nil, {0}},
		},
		{
			name: "read-your-own-delta does not drop earlier deltas",
			txs: packedWithMetadata(
				TxMetadata{CommWriteSet: keys("bal")},
				TxMetadata{ReadSet: keys("bal"), CommWriteSet: keys("bal")},
				TxMetadata{ReadSet: keys("bal")},
			),
			preds: [][]uint32{nil, {0}, {0, 1}},
		},
		{
			name: "predecessors sorted regardless of map order",
			txs: packedWithMetadata(
				TxMetadata{WriteSet: keys("a")},
				TxMetadata{WriteSet: keys("b")},
				TxMetadata{WriteSet: keys("c")},
				TxMetadata{WriteSet: keys("d")},
				TxMetadata{ReadSet: keys("d", "c", "b", "a")},
			),
			preds: [][]uint32{nil, nil, nil, nil, {0, 1, 2, 3}},
		},
		{
			name: "unrelated keys stay independent",
			txs: packedWithMetadata(
				TxMetadata{WriteSet: keys("x")},
				TxMetadata{ReadSet: keys("y"), WriteSet: keys("y")},
				TxMetadata{ReadSet: keys("y")},
			),
			preds: [][]uint32{nil, nil, {1}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dag, err := BuildDependencyDAG(tt.txs)
			require.NoError(t, err)
			require.NoError(t, dag.ValidateForBlock(len(tt.txs)))
			require.Len(t, dag.Preds, len(tt.preds))
			for b := range tt.preds {
				if len(tt.preds[b]) == 0 {
					require.Empty(t, dag.Preds[b], "tx %d", b)
					continue
				}
				require.Equal(t, tt.preds[b], dag.Preds[b], "tx %d", b)
			}
		})
	}
}

// TestBuildDependencyDAGLongestPathMatchesSequentialFill pins the DAG against
// the chain bookkeeping sequential_fill does as it packs: both follow the last
// writer of each key, and sequential_fill's chain only follows WriteSet
// writers, so with no delta writes the DAG's longest path must equal it
// exactly, including when an older writer of a key sits deeper than the last.
func TestBuildDependencyDAGLongestPathMatchesSequentialFill(t *testing.T) {
	policy, err := NewSequentialFillPolicy(Constraints{Workers: 1, GasLimit: 10_000_000, LookaheadBatches: 1})
	require.NoError(t, err)
	metas := []TxMetadata{
		{GasUsed: 21000, WriteSet: keys("a")},
		{GasUsed: 21000, ReadSet: keys("a"), WriteSet: keys("b")},
		{GasUsed: 21000, WriteSet: keys("c")},
		{GasUsed: 21000, ReadSet: keys("b", "c"), WriteSet: keys("d")},
		{GasUsed: 21000, ReadSet: keys("z")},
		{GasUsed: 21000, ReadSet: keys("d")},
		{GasUsed: 21000, WriteSet: keys("d")}, // shallower, later writer of d
		{GasUsed: 21000, ReadSet: keys("d")},  // depends on tx6 only: depth 2, not 5
	}
	for i, m := range metas {
		res, err := policy.PushCandidate(Candidate{Tx: newTestTx(uint64(i)), Metadata: m, Sequence: uint64(i)})
		require.NoError(t, err)
		require.True(t, res.CandidateIncluded)
		require.Nil(t, res.EmittedBlock)
	}
	packed, _, err := policy.ForceEmitCurrent()
	require.NoError(t, err)
	require.Len(t, packed.Txs, len(metas))
	dag, err := BuildDependencyDAG(packed.Txs)
	require.NoError(t, err)
	require.Equal(t, 4, packed.LongestChain) // a -> b -> d -> reader of d
	require.Equal(t, packed.LongestChain, dag.LongestPath())
	require.Equal(t, []uint32{6}, dag.Preds[7])
}

// dagRecordingAssembler is a fakeAssembler that also implements
// DependencyDAGAssembler, recording what the builder hands it.
type dagRecordingAssembler struct {
	fakeAssembler
	dags         []*blockexecutor.DependencyDAG
	plainEmits   int
	withDAGEmits int
}

func (a *dagRecordingAssembler) EmitCurrent(packed *PackedBlock, schedule *blockexecutor.Schedule) (*types.Block, error) {
	a.plainEmits++
	return a.fakeAssembler.EmitCurrent(packed, schedule)
}

func (a *dagRecordingAssembler) EmitCurrentWithDAG(packed *PackedBlock, schedule *blockexecutor.Schedule, dag *blockexecutor.DependencyDAG) (*types.Block, error) {
	a.withDAGEmits++
	a.dags = append(a.dags, dag)
	return a.fakeAssembler.EmitCurrent(packed, schedule)
}

// Three transactions: 0 writes x, 1 reads x and writes y, 2 reads y and x.
var dagTestMetadata = map[uint64]TxMetadata{
	0: {WriteSet: keys("x")},
	1: {ReadSet: keys("x"), WriteSet: keys("y")},
	2: {ReadSet: keys("x", "y")},
}

func feedDAGTestTxs(t *testing.T, builder *TxnBatchBuilder) []*EmittedBlock {
	t.Helper()
	for i := range 3 {
		emitted, err := builder.ProcessTx(newTestTx(uint64(i)), 1, i)
		require.NoError(t, err)
		require.Empty(t, emitted)
	}
	emitted, err := builder.Finish()
	require.NoError(t, err)
	require.Len(t, emitted, 1)
	return emitted
}

func TestTxnBatchBuilderDependencyDAGOffByDefault(t *testing.T) {
	assembler := &dagRecordingAssembler{fakeAssembler: fakeAssembler{metadataBySeq: dagTestMetadata}}
	builder := newTestTxnBatchBuilder(newScriptedPolicy(), assembler, 1)
	emitted := feedDAGTestTxs(t, builder)
	require.Nil(t, emitted[0].DependencyDAG)
	require.Equal(t, 1, assembler.plainEmits)
	require.Equal(t, 0, assembler.withDAGEmits)
}

func TestTxnBatchBuilderEmitsDependencyDAGOnDemand(t *testing.T) {
	assembler := &dagRecordingAssembler{fakeAssembler: fakeAssembler{metadataBySeq: dagTestMetadata}}
	builder := newTestTxnBatchBuilder(newScriptedPolicy(), assembler, 1)
	builder.SetEmitDependencyDAG(true)
	emitted := feedDAGTestTxs(t, builder)
	dag := emitted[0].DependencyDAG
	require.NotNil(t, dag)
	require.Equal(t, [][]uint32{nil, {0}, {0, 1}}, [][]uint32{dag.Preds[0], dag.Preds[1], dag.Preds[2]})
	// The assembler that can store it got it, through the extension.
	require.Equal(t, 0, assembler.plainEmits)
	require.Equal(t, 1, assembler.withDAGEmits)
	require.Same(t, dag, assembler.dags[0])
}

func TestTxnBatchBuilderDependencyDAGWithoutStoringAssembler(t *testing.T) {
	// A plain assembler (no DependencyDAGAssembler) keeps receiving EmitCurrent;
	// the DAG is still reported on the emitted block.
	assembler := &fakeAssembler{metadataBySeq: dagTestMetadata}
	builder := newTestTxnBatchBuilder(newScriptedPolicy(), assembler, 1)
	builder.SetEmitDependencyDAG(true)
	emitted := feedDAGTestTxs(t, builder)
	require.NotNil(t, emitted[0].DependencyDAG)
	require.Equal(t, 3, emitted[0].DependencyDAG.EdgeCount())
	require.Len(t, assembler.emitted, 1)
}

func TestLevelDBBlockWriterStoresDependencyDAG(t *testing.T) {
	signer := types.LatestSignerForChainID(replicaTestChainID)
	rng := newReplicaRange(t, signer, 2, 1) // height 1: two txs, height 2: one tx
	blocks := make([]*types.Block, len(rng.encoded))
	for i, raw := range rng.encoded {
		blocks[i] = new(types.Block)
		require.NoError(t, rlp.DecodeBytes(raw, blocks[i]))
	}
	dir := t.TempDir()
	writer, err := NewLevelDBBlockWriter(dir)
	require.NoError(t, err)
	dag1 := &blockexecutor.DependencyDAG{Preds: [][]uint32{nil, {0}}}
	require.NoError(t, writer.WriteBlock(blocks[0], nil, dag1))
	// A DAG whose node count does not match the block is refused before
	// anything for that height enters the batch: height 2 is absent below
	// until it is written again, correctly, with no DAG.
	before := writer.batch.Size()
	err = writer.WriteBlock(blocks[1], nil, dag1)
	require.ErrorContains(t, err, "dependency DAG for block 2: dependency DAG has 2 transactions, block has 1")
	require.Equal(t, before, writer.batch.Size(), "rejected write must leave the batch untouched")
	require.NoError(t, writer.WriteBlock(blocks[1], nil, nil))
	require.NoError(t, writer.Close())

	tc := tests.NewTestContextWithArgs(context.Background(), logging.NoLog{}, t.Errorf, func(r any) { t.Errorf("panic in test context: %v", r) })
	defer tc.Recover()
	ch, err := reexecute.CreateBlockChanFromLevelDB(tc, dir, 1, 2, 2)
	require.NoError(t, err)
	var results []reexecute.BlockResult
	for res := range ch {
		require.NoError(t, res.Err)
		results = append(results, res)
	}
	require.Len(t, results, 2)

	require.Equal(t, uint64(1), results[0].Height)
	require.Nil(t, results[0].ScheduleBytes)
	got, err := reexecute.DecodeDependencyDAG(results[0].DAGBytes)
	require.NoError(t, err)
	require.NoError(t, got.ValidateForBlock(2))
	require.Equal(t, []uint32{0}, got.Preds[1])
	require.Empty(t, got.Preds[0])

	require.Equal(t, uint64(2), results[1].Height)
	require.Nil(t, results[1].DAGBytes)
}

func readCSV(t *testing.T, path string) [][]string {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	require.NoError(t, err)
	return rows
}

func TestSummaryBuilderDependencyDAGMetrics(t *testing.T) {
	constraints := Constraints{Workers: 1, GasLimit: 100_000}
	// tx0 and tx1 delta-write bal; tx2 reads bal; tx3 reads x (no writer).
	// sequential_fill's chain ignores delta writers, so it would report 1; the
	// DAG has tx0 -> tx2 and tx1 -> tx2, path 2.
	block1 := PackedBlock{GasLimit: 100_000, Height: 1, LongestChain: 1, Txs: packedWithMetadata(
		TxMetadata{GasUsed: 21_000, CommWriteSet: keys("bal")},
		TxMetadata{GasUsed: 21_000, CommWriteSet: keys("bal")},
		TxMetadata{GasUsed: 21_000, ReadSet: keys("bal")},
		TxMetadata{GasUsed: 21_000, ReadSet: keys("x")},
	)}
	dag1, err := BuildDependencyDAG(block1.Txs) // {nil, nil, {0,1}, nil}: 2 edges, in-degree 2, path 2
	require.NoError(t, err)
	require.Equal(t, [][]uint32{nil, nil, {0, 1}, nil}, [][]uint32{dag1.Preds[0], dag1.Preds[1], dag1.Preds[2], dag1.Preds[3]})
	block2 := PackedBlock{GasLimit: 100_000, Height: 2, LongestChain: 1, Txs: packedWithMetadata(
		TxMetadata{GasUsed: 21_000}, TxMetadata{GasUsed: 21_000},
	)}
	dag2, err := BuildDependencyDAG(block2.Txs) // no edges, path 1
	require.NoError(t, err)

	t.Run("with DAGs", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "ibp.csv")
		w, err := NewIBPCSVWriterWithOptions(path, IBPCSVOptions{DependencyDAG: true})
		require.NoError(t, err)
		sb := NewSummaryBuilder("test", constraints)
		sb.SetIBPWriter(w)
		sb.EnableDependencyDAG()
		require.NotNil(t, sb.Summary().DependencyDAG, "enabled before any block")
		require.NoError(t, sb.ObserveEmittedBlockWithDAG(block1, nil, false, dag1))
		require.NoError(t, sb.ObserveEmittedBlockWithDAG(block2, nil, true, dag2))
		require.NoError(t, w.Close())

		s := sb.Summary()
		require.Equal(t, &DependencyDAGSummary{
			Blocks:            2,
			TotalEdges:        2,
			AverageEdgesPerTx: 2.0 / 6.0,
			MaxInDegree:       2,
			TotalLongestPath:  3,
			MaxLongestPath:    2,
			txCount:           6,
		}, s.DependencyDAG)
		// Block 1: sequential_fill-style chain 1, DAG path 2 (see the fixture).
		// The pre-existing figures are untouched.
		require.Equal(t, 2, s.TotalLongestChain)

		rows := readCSV(t, path)
		require.Len(t, rows, 3)
		header := rows[0]
		require.Equal(t, []string{"dag_edges", "dag_max_in_degree", "dag_longest_path"}, header[len(header)-3:])
		require.Equal(t, []string{"2", "2", "2"}, rows[1][len(header)-3:])
		require.Equal(t, []string{"0", "0", "1"}, rows[2][len(header)-3:])
		require.Equal(t, "1", rows[1][3], "longest_chain column still the policy's")
	})

	t.Run("default off", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "ibp.csv")
		w, err := NewIBPCSVWriter(path)
		require.NoError(t, err)
		sb := NewSummaryBuilder("test", constraints)
		sb.SetIBPWriter(w)
		require.NoError(t, sb.ObserveEmittedBlock(block1, nil, false))
		require.NoError(t, w.Close())
		s := sb.Summary()
		require.Nil(t, s.DependencyDAG)
		encoded, err := json.Marshal(s)
		require.NoError(t, err)
		require.NotContains(t, string(encoded), "dependency_dag")
		rows := readCSV(t, path)
		require.Len(t, rows, 2)
		require.Equal(t, "stream_utilization", rows[0][len(rows[0])-1], "header unchanged without the option")
		require.Len(t, rows[1], len(rows[0]))
	})

	t.Run("a block with a DAG enables the summary on its own", func(t *testing.T) {
		sb := NewSummaryBuilder("test", constraints)
		require.NoError(t, sb.ObserveEmittedBlockWithDAG(block2, nil, false, dag2))
		s := sb.Summary()
		require.NotNil(t, s.DependencyDAG)
		require.Equal(t, 1, s.DependencyDAG.Blocks)
		require.Equal(t, 0.0, s.DependencyDAG.AverageEdgesPerTx)
	})
}
