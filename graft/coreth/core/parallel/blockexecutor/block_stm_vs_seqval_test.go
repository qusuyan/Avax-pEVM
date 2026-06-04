package blockexecutor

import (
	"context"
	"math"
	"math/big"
	mrand "math/rand/v2"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	coreparams "github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/crypto"
	"github.com/ava-labs/libevm/triedb"
	"github.com/holiman/uint256"
)

// TestWhyBlockSTMBeatsSeqvalUnderConflict runs an IDENTICAL read-hash-write
// workload under both the BlockSTM and the sequential-validate executors, across
// worker counts, and reports the re-execution count of each. It isolates the one
// structural difference between them: BlockSTM publishes a tx's writes at
// EXECUTION time (multi-version store), while sequential-validate only applies
// writes at COMMIT time, in tx-index order (last-writer-wins state). The
// prediction: seqval's reexec count climbs steeply with worker count (more txns
// run ahead of the serial commit frontier, all reading stale committed state),
// while BlockSTM's stays low (successors read predecessors' speculative writes as
// soon as they execute). Run with -v.
func TestWhyBlockSTMBeatsSeqvalUnderConflict(t *testing.T) {
	const (
		txCount    = 600
		slots      = 20
		meanRounds = 20
	)
	addr := common.HexToAddress("0x000000000000000000000000000000000000c0de")

	// Compare uniform per-tx work against geometric variance (most txns short, a
	// few long) at the SAME mean. Build roundsOf once per mode so both executors
	// and all worker counts see the identical workload.
	for _, mode := range []string{"uniform", "geometric"} {
		roundsOf := buildRoundsPlan(mode, txCount, meanRounds)
		t.Logf("=== %s rounds (mean %d): %d RMW txns over %d slots; total=%d max=%d ===",
			mode, meanRounds, txCount, slots, sumInts(roundsOf), maxInt(roundsOf))
		t.Logf("%-8s %-18s %-18s", "workers", "block-stm reexec", "seqval reexec")
		for _, workers := range []int{1, 2, 4, 6, 8} {
			bstm := runConflictWorkload(t, ExecutorTypeBlockSTM, workers, txCount, slots, roundsOf, addr)
			seqv := runConflictWorkload(t, ExecutorTypeSequentialValidate, workers, txCount, slots, roundsOf, addr)
			t.Logf("%-8d %-18d %-18d", workers, sumReexec(bstm), sumReexec(seqv))
		}
	}
}

// buildRoundsPlan produces per-tx KECCAK round counts: uniform (every tx = mean)
// or geometric (mean preserved, heavy tail) so total work matches across modes.
func buildRoundsPlan(mode string, txCount, mean int) []int {
	r := make([]int, txCount)
	if mode == "geometric" {
		rng := mrand.New(mrand.NewPCG(7, 7))
		for i := range r {
			r[i] = geoRounds(rng, mean)
		}
		return r
	}
	for i := range r {
		r[i] = mean
	}
	return r
}

func geoRounds(rng *mrand.Rand, mean int) int {
	if mean <= 1 {
		return 1
	}
	p := 1.0 / float64(mean)
	k := 1 + int(math.Floor(math.Log(1.0-rng.Float64())/math.Log(1.0-p)))
	if k < 1 {
		k = 1
	} else if k > 100*mean {
		k = 100 * mean
	}
	return k
}

func sumInts(xs []int) int {
	s := 0
	for _, x := range xs {
		s += x
	}
	return s
}

func maxInt(xs []int) int {
	m := 0
	for _, x := range xs {
		if x > m {
			m = x
		}
	}
	return m
}

func sumReexec(res RunResult) int64 {
	var s int64
	for _, c := range res.ReexecCounts {
		s += c
	}
	return s
}

// runConflictWorkload builds a fresh state + runtime for the given executor and
// runs the same RMW-with-hashing workload, returning its RunResult.
func runConflictWorkload(t *testing.T, executorType string, workers, txCount, slots int, roundsOf []int, addr common.Address) RunResult {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	seedState, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("seed state: %v", err)
	}
	seedState.CreateAccount(addr)
	seedState.SetBalance(addr, uint256.NewInt(1_000_000))
	root, err := seedState.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("trie commit: %v", err)
	}
	statedb, err := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("recreate state: %v", err)
	}

	txs := make(types.Transactions, txCount)
	hashes := make([]common.Hash, txCount)
	for i := range txs {
		txs[i] = types.NewTx(&types.LegacyTx{Nonce: uint64(i), Gas: 100_000})
		hashes[i] = txs[i].Hash()
	}

	var blockState parallel.BlockState
	switch executorType {
	case ExecutorTypeBlockSTM:
		blockState = parallel.NewStateDBBlockSTMBlockState(statedb, hashes, workers)
	case ExecutorTypeSequentialValidate:
		rules := coreparams.TestChainConfig.Rules(big.NewInt(0), false, 0)
		pricer, perr := parallel.NewDefaultStateAccessGasPricer(rules)
		if perr != nil {
			t.Fatalf("gas pricer: %v", perr)
		}
		blockState = parallel.NewStateDBLastWriterBlockState(statedb, hashes, workers, pricer)
	default:
		t.Fatalf("unsupported executor %q", executorType)
	}

	exec := func(_ context.Context, _ int, txIndex int, _ any, txState parallel.TxnState, _ *vm.EVM, _ uint64) (*ExecutionResult, error) {
		slot := common.BigToHash(big.NewInt(int64(txIndex % slots)))
		h := txState.GetState(addr, slot) // read first (creates the read-write conflict)
		for r := 0; r < roundsOf[txIndex]; r++ {
			h = crypto.Keccak256Hash(h[:])
		}
		txState.SetState(addr, slot, h) // write back
		return &ExecutionResult{GasUsed: 21_000}, nil
	}

	runtimeCfg := &Runtime{
		Txs:             txs,
		BlockState:      blockState,
		BlockGasLimit:   1_000_000_000,
		TxnStateFactory: parallel.NewParallelBaseTxnState,
		NewWorkerEVM: func(_ int, st vm.StateDB) (*vm.EVM, error) {
			return vm.NewEVM(vm.BlockContext{
				CanTransfer: func(vm.StateDB, common.Address, *uint256.Int) bool { return true },
				Transfer:    func(vm.StateDB, common.Address, common.Address, *uint256.Int) {},
			}, vm.TxContext{}, st, coreparams.TestChainConfig, vm.Config{}), nil
		},
		ParseTx: func(txIndex int, _ *types.Transaction) (any, error) { return txIndex, nil },
		ExecuteTx: func(ctx context.Context, workerID, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
			return exec(ctx, workerID, txIndex, parsed, txState, evm, remainingGas)
		},
		BuildReceipt: func(txIndex int, _ parallel.TxnState, e *ExecutionResult, cumulativeGasUsed uint64) *types.Receipt {
			return &types.Receipt{TransactionIndex: uint(txIndex), CumulativeGasUsed: cumulativeGasUsed, GasUsed: e.GasUsed}
		},
		WriteBack: func() error {
			if wb, ok := blockState.(interface{ WriteBack(bool) error }); ok {
				return wb.WriteBack(true)
			}
			return nil
		},
	}

	var ex Executor
	switch executorType {
	case ExecutorTypeBlockSTM:
		ex, err = newBlockSTMExecutor(Config{Workers: workers}, runtimeCfg)
	case ExecutorTypeSequentialValidate:
		ex, err = newSequentialValidateExecutor(Config{Workers: workers}, runtimeCfg)
	}
	if err != nil {
		t.Fatalf("new %s executor: %v", executorType, err)
	}
	res, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("run %s: %v", executorType, err)
	}
	if len(res.Receipts) != txCount {
		t.Fatalf("%s: expected %d receipts, got %d", executorType, txCount, len(res.Receipts))
	}
	return res
}
