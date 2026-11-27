package repack

import (
	"encoding/csv"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/ava-labs/libevm/core/types"
)

// TestTxnBatchBuilderStampsSourceIndexAndArrivalHeight checks that every packed
// transaction carries its position in its source block and the height of the
// block that was open when it arrived, including a transaction that was deferred
// to pending (and so re-observed) before landing in a later block.
func TestTxnBatchBuilderStampsSourceIndexAndArrivalHeight(t *testing.T) {
	// 50_000 gas holds two 21_000-gas test txs; the third overflows, seals the
	// block, is deferred, and is replayed into the fresh block.
	policy, err := NewSequentialFillPolicy(Constraints{Workers: 1, GasLimit: 50_000, LookaheadBatches: 8})
	if err != nil {
		t.Fatal(err)
	}
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 8)

	var emitted []*EmittedBlock
	feed := func(batchID uint64, nonces ...uint64) {
		for i, nonce := range nonces {
			out, err := builder.ProcessTx(newTestTx(nonce), batchID, i)
			if err != nil {
				t.Fatalf("process tx %d: %v", nonce, err)
			}
			emitted = append(emitted, out...)
		}
		out, err := builder.EndTxnBatch(batchID)
		if err != nil {
			t.Fatalf("end batch %d: %v", batchID, err)
		}
		emitted = append(emitted, out...)
	}
	feed(7, 100, 101, 102)
	feed(8, 103)
	out, err := builder.Finish()
	if err != nil {
		t.Fatal(err)
	}
	emitted = append(emitted, out...)

	type stamp struct {
		nonce, seq, batch, arrival uint64
		index                      int
	}
	var got [][]stamp
	for _, eb := range emitted {
		var block []stamp
		for _, pt := range eb.Packed.Txs {
			c := pt.Candidate
			block = append(block, stamp{nonce: c.Tx.Nonce(), seq: c.Sequence, batch: c.BatchID, arrival: c.ArrivalHeight, index: c.SourceIndex})
		}
		got = append(got, block)
	}
	// The builder assigns sequences 0.. in feed order. fakeAssembler numbers
	// blocks from 1 in emission order. Nonce 102 arrived while block 1 was open,
	// overflowed it, and was placed into block 2 after being re-observed, keeping
	// its first-observation stamps. Nonce 103 is the first tx of batch 8 and
	// arrived while block 2 was open.
	want := [][]stamp{
		{{nonce: 100, seq: 0, batch: 7, arrival: 1, index: 0}, {nonce: 101, seq: 1, batch: 7, arrival: 1, index: 1}},
		{{nonce: 102, seq: 2, batch: 7, arrival: 1, index: 2}, {nonce: 103, seq: 3, batch: 8, arrival: 2, index: 0}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("stamps mismatch\n got %+v\nwant %+v", got, want)
	}
}

// TestSummaryBuilderStreamsTxLog checks that ObserveEmittedBlock writes one
// txlog row per packed transaction with the origin, arrival, gas and placement
// columns, using the emitted block's height as the placement block.
func TestSummaryBuilderStreamsTxLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "txlog.csv")
	w, err := NewTxLogCSVWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	sb := NewSummaryBuilder("test", Constraints{Workers: 2, GasLimit: 1_000_000})
	sb.SetTxLogWriter(w)

	tx0 := newTestTx(0)
	tx1 := newTestTx(1)
	tx2 := newTestTx(2)
	packed := PackedBlock{
		GasLimit: 1_000_000,
		Txs: []PackedTx{
			{
				Candidate: Candidate{
					Tx: tx0, BatchID: 500, Sequence: 0, SourceIndex: 3, ArrivalHeight: 41,
					Metadata: TxMetadata{GasUsed: 23_300, DeferredGas: 300},
					receipt:  &types.Receipt{GasUsed: 21_000},
				},
				Execute: Placement{WorkerID: 1, StartGas: 0, EndGas: 23_000},
			},
			{
				// No metadata: sched_gas falls back to the tx gas limit.
				Candidate: Candidate{Tx: tx1, BatchID: 501, Sequence: 1, SourceIndex: 0, ArrivalHeight: 42},
				Execute:   Placement{WorkerID: 0, StartGas: 7_000, EndGas: 28_000},
			},
			{
				// Metadata that claims more deferred gas than gas used: what is
				// logged is what the policy placed it with, one gas on the clock.
				Candidate: Candidate{
					Tx: tx2, BatchID: 501, Sequence: 2, SourceIndex: 1, ArrivalHeight: 42,
					Metadata: TxMetadata{GasUsed: 21_000, DeferredGas: 30_000},
				},
				Execute: Placement{WorkerID: 0, StartGas: 28_002, EndGas: 28_003},
			},
		},
	}
	block := types.NewBlockWithHeader(&types.Header{Number: big.NewInt(42), GasUsed: 42_000}).
		WithBody(types.Body{Transactions: packed.Transactions()})
	if err := sb.ObserveEmittedBlock(packed, block, false); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	want := [][]string{
		{"src_height", "src_index", "arrival_height", "sched_gas", "block_height", "worker", "start_gas", "deferred_gas"},
		{"500", "3", "41", "23300", "42", "1", "0", "300"},
		{"501", "0", "42", "21000", "42", "0", "7000", "0"},
		{"501", "1", "42", "21000", "42", "0", "28002", "20999"},
	}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("txlog rows mismatch\n got %q\nwant %q", rows, want)
	}
}
