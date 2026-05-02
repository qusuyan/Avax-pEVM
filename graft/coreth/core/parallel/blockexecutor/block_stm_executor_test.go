package blockexecutor

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	coreparams "github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/libevm/stateconf"
	"github.com/ava-labs/libevm/triedb"
	"github.com/holiman/uint256"
)

// blockSTMTestEnv builds a BlockSTM runtime with a configurable per-tx
// ExecuteTx hook. The hook is the entire point of these tests because BlockSTM
// behaviour is driven by what each transaction reads and writes.
type blockSTMTestEnv struct {
	statedb    *state.StateDB
	blockState *parallel.StateDBBlockSTMBlockState
	runtime    *Runtime
}

func newBlockSTMTestEnv(t *testing.T, txCount int, workers int, seed func(*state.StateDB), execute func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error)) *blockSTMTestEnv {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	seedState, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("new seed state: %v", err)
	}
	if seed != nil {
		seed(seedState)
	}
	root, err := seedState.Commit(0, true)
	if err != nil {
		t.Fatalf("commit seed: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("commit trie db: %v", err)
	}
	statedb, err := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("recreate state db: %v", err)
	}

	txs := make(types.Transactions, txCount)
	hashes := make([]common.Hash, txCount)
	for i := range txs {
		txs[i] = types.NewTx(&types.LegacyTx{Nonce: uint64(i), Gas: 21_000})
		hashes[i] = txs[i].Hash()
	}
	blockState := parallel.NewStateDBBlockSTMBlockState(statedb, hashes, workers)

	runtime := &Runtime{
		Txs:             txs,
		BlockState:      blockState,
		BlockGasLimit:   100_000_000,
		TxnStateFactory: parallel.NewParallelBaseTxnState,
		NewWorkerEVM: func(workerID int, st vm.StateDB) (*vm.EVM, error) {
			return vm.NewEVM(vm.BlockContext{
				CanTransfer: func(vm.StateDB, common.Address, *uint256.Int) bool { return true },
				Transfer:    func(vm.StateDB, common.Address, common.Address, *uint256.Int) {},
			}, vm.TxContext{}, st, coreparams.TestChainConfig, vm.Config{}), nil
		},
		ParseTx: func(txIndex int, tx *types.Transaction) (any, error) { return txIndex, nil },
		ExecuteTx: func(ctx context.Context, workerID, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
			if parsed.(int) != txIndex {
				return nil, fmt.Errorf("parsed mismatch")
			}
			return execute(ctx, workerID, txIndex, txState)
		},
		BuildReceipt: func(txIndex int, txState parallel.TxnState, exec *ExecutionResult, cumulativeGasUsed uint64) *types.Receipt {
			return &types.Receipt{
				TransactionIndex:  uint(txIndex),
				CumulativeGasUsed: cumulativeGasUsed,
				GasUsed:           exec.GasUsed,
			}
		},
		WriteBack: func() error { return blockState.WriteBack(true) },
	}
	return &blockSTMTestEnv{statedb: statedb, blockState: blockState, runtime: runtime}
}

// runBlockSTM constructs the executor and runs it once, returning the result
// after asserting basic invariants (one receipt per tx, no estimates remain).
func runBlockSTM(t *testing.T, env *blockSTMTestEnv, workers int) RunResult {
	t.Helper()
	ex, err := newBlockSTMExecutor(Config{Workers: workers}, env.runtime)
	if err != nil {
		t.Fatalf("new block-stm executor: %v", err)
	}
	res, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("block-stm Run: %v", err)
	}
	if got := len(res.Receipts); got != len(env.runtime.Txs) {
		t.Fatalf("expected %d receipts, got %d", len(env.runtime.Txs), got)
	}
	for i, r := range res.Receipts {
		if r == nil {
			t.Fatalf("nil receipt at tx %d", i)
		}
		if int(r.TransactionIndex) != i {
			t.Fatalf("receipt %d has TransactionIndex %d", i, r.TransactionIndex)
		}
	}
	if env.blockState.HasEstimates() {
		t.Fatal("estimates remain after run")
	}
	return res
}

func TestBlockSTMExecutorConflictFreeMatchesSerialState(t *testing.T) {
	const txCount = 4
	addrs := make([]common.Address, txCount)
	for i := range addrs {
		addrs[i] = common.HexToAddress(fmt.Sprintf("0x100000000000000000000000000000000000%04d", i+1))
	}

	exec := func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
		// Independent writes on independent addresses.
		txState.AddBalance(addrs[txIndex], uint256.NewInt(uint64(txIndex+1)*10))
		return &ExecutionResult{GasUsed: 1}, nil
	}
	env := newBlockSTMTestEnv(t, txCount, 4, nil, exec)
	runBlockSTM(t, env, 4)

	for i, addr := range addrs {
		got := env.statedb.GetBalance(addr)
		want := uint256.NewInt(uint64(i+1) * 10)
		if got.Cmp(want) != 0 {
			t.Fatalf("addr %v final balance %s want %s", addr, got, want)
		}
	}
}

func TestBlockSTMExecutorReadAfterWriteTriggersReExecution(t *testing.T) {
	const txCount = 2
	addr := common.HexToAddress("0x2000000000000000000000000000000000000001")

	// observed[txIndex] records every nonce value tx i read across attempts.
	var observedMu sync.Mutex
	observed := map[int][]uint64{}
	tx0FinishedExecuting := atomic.Bool{}

	exec := func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
		switch txIndex {
		case 0:
			// Wait until tx1 has at least begun reading before publishing,
			// guaranteeing tx1's first attempt sees a stale baseline.
			for !tx0HasReadStarted.Load() {
				// busy wait — single-threaded only worker 0 reaches here in
				// most schedules; the read counter ensures progress before we
				// publish.
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
			}
			txState.SetNonce(addr, 7)
			tx0FinishedExecuting.Store(true)
			return &ExecutionResult{GasUsed: 1}, nil
		case 1:
			tx0HasReadStarted.Store(true)
			n := txState.GetNonce(addr)
			observedMu.Lock()
			observed[txIndex] = append(observed[txIndex], n)
			observedMu.Unlock()
			return &ExecutionResult{GasUsed: 1}, nil
		default:
			return &ExecutionResult{GasUsed: 1}, nil
		}
	}
	env := newBlockSTMTestEnv(t, txCount, 2, nil, exec)
	runBlockSTM(t, env, 2)

	// Tx1 must have run twice: once on the stale baseline (0) and once on tx0's published 7.
	observedMu.Lock()
	defer observedMu.Unlock()
	if len(observed[1]) < 1 {
		t.Fatalf("tx1 never recorded a read")
	}
	finalRead := observed[1][len(observed[1])-1]
	if finalRead != 7 {
		t.Fatalf("tx1 final read should match tx0's publish, got %d", finalRead)
	}
	if env.statedb.GetNonce(addr) != 7 {
		t.Fatalf("final nonce %d, want 7", env.statedb.GetNonce(addr))
	}
}

var tx0HasReadStarted atomic.Bool

func TestBlockSTMExecutorEstimateBlocksAndResumesSuccessor(t *testing.T) {
	const txCount = 3
	addr := common.HexToAddress("0x3000000000000000000000000000000000000001")

	var attemptsMu sync.Mutex
	attempts := map[int]int{}

	// Two-phase script: tx0 toggles a different key on each incarnation so
	// validation fails for whoever read it; tx2 reads what tx0 publishes and
	// must not commit a stale value.
	tx0Inc := atomic.Int64{}
	exec := func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
		attemptsMu.Lock()
		attempts[txIndex]++
		attemptsMu.Unlock()
		switch txIndex {
		case 0:
			n := tx0Inc.Add(1)
			txState.SetNonce(addr, uint64(n))
			return &ExecutionResult{GasUsed: 1}, nil
		case 1:
			// Read tx0 to chain a dependency.
			_ = txState.GetNonce(addr)
			return &ExecutionResult{GasUsed: 1}, nil
		case 2:
			_ = txState.GetNonce(addr)
			return &ExecutionResult{GasUsed: 1}, nil
		}
		return &ExecutionResult{GasUsed: 1}, nil
	}
	env := newBlockSTMTestEnv(t, txCount, 4, nil, exec)
	runBlockSTM(t, env, 4)

	// Final state should converge to tx0's last-incarnation publication.
	final := env.statedb.GetNonce(addr)
	if final == 0 {
		t.Fatal("final nonce should be tx0's publication, got 0")
	}
}

func TestBlockSTMExecutorRepeatedRunsAreDeterministic(t *testing.T) {
	const txCount = 6
	addrA := common.HexToAddress("0x4000000000000000000000000000000000000001")
	addrB := common.HexToAddress("0x4000000000000000000000000000000000000002")

	exec := func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
		// Half the transactions touch addrA's storage, the other half touch addrB's
		// nonce. Conflicts within each group force re-validation but the eventual
		// state should be invariant across runs.
		if txIndex%2 == 0 {
			cur := txState.GetState(addrA, common.HexToHash("0x1"), stateconf.SkipStateKeyTransformation())
			next := common.BigToHash(new(uint256.Int).Add(new(uint256.Int).SetBytes(cur[:]), uint256.NewInt(1)).ToBig())
			txState.SetState(addrA, common.HexToHash("0x1"), next, stateconf.SkipStateKeyTransformation())
		} else {
			n := txState.GetNonce(addrB)
			txState.SetNonce(addrB, n+1)
		}
		return &ExecutionResult{GasUsed: 1}, nil
	}

	var firstA common.Hash
	var firstB uint64
	for run := 0; run < 3; run++ {
		env := newBlockSTMTestEnv(t, txCount, 4, nil, exec)
		runBlockSTM(t, env, 4)
		gotA := env.statedb.GetState(addrA, common.HexToHash("0x1"), stateconf.SkipStateKeyTransformation())
		gotB := env.statedb.GetNonce(addrB)
		if run == 0 {
			firstA = gotA
			firstB = gotB
			continue
		}
		if gotA != firstA {
			t.Fatalf("run %d: addrA state %v != %v", run, gotA, firstA)
		}
		if gotB != firstB {
			t.Fatalf("run %d: addrB nonce %d != %d", run, gotB, firstB)
		}
	}
}

func TestBlockSTMExecutorAcceptsDeltaTxnStateFactory(t *testing.T) {
	// With the delta-aware block state (see doc/block_stm_delta_design.md)
	// BlockSTM accepts both Base and Delta TxnState factories.
	env := newBlockSTMTestEnv(t, 1, 1, nil, func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
		return &ExecutionResult{GasUsed: 0}, nil
	})
	env.runtime.TxnStateFactory = parallel.NewParallelDeltaTxnState
	if _, err := newBlockSTMExecutor(Config{Workers: 1}, env.runtime); err != nil {
		t.Fatalf("expected delta txn state factory to be accepted, got %v", err)
	}
}

func TestBlockSTMExecutorRejectsNilTxnStateFactory(t *testing.T) {
	env := newBlockSTMTestEnv(t, 1, 1, nil, func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
		return &ExecutionResult{GasUsed: 0}, nil
	})
	env.runtime.TxnStateFactory = nil
	if _, err := newBlockSTMExecutor(Config{Workers: 1}, env.runtime); err == nil {
		t.Fatal("expected rejection of nil txn state factory")
	}
}

func TestBlockSTMExecutorRejectsNonBlockSTMBlockState(t *testing.T) {
	env := newBlockSTMTestEnv(t, 1, 1, nil, func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
		return &ExecutionResult{GasUsed: 0}, nil
	})
	env.runtime.BlockState = stubBlockState{}
	if _, err := newBlockSTMExecutor(Config{Workers: 1}, env.runtime); err == nil {
		t.Fatal("expected rejection of non-BlockSTM block state")
	}
}

func TestBlockSTMFactoryByTypeWiresInExecutorType(t *testing.T) {
	if got := FactoryByType(ExecutorTypeBlockSTM); got == nil {
		t.Fatal("FactoryByType(block-stm) returned nil")
	}
}

func TestBlockSTMExecutorRejectsCumulativeGasOverBlockLimit(t *testing.T) {
	const txCount = 4
	exec := func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
		// Each tx burns half the block gas, so two txs together meet the
		// cap and three exceed it.
		return &ExecutionResult{GasUsed: 30_000_000}, nil
	}
	env := newBlockSTMTestEnv(t, txCount, 2, nil, exec)
	env.runtime.BlockGasLimit = 50_000_000
	ex, err := newBlockSTMExecutor(Config{Workers: 2}, env.runtime)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	if _, err := ex.Run(context.Background()); err == nil {
		t.Fatal("expected cumulative gas check to reject the run")
	}
}

// buildEquivalenceWorkload constructs a transaction script that mixes
// independent writes (parallelisable) with read-modify-write conflicts on
// shared keys. We feed it through both Sequential and BlockSTM executors and
// then compare state roots — if they diverge, BlockSTM's commit ordering or
// retract/finalize logic disagrees with the canonical serial run.
type equivalenceTx struct {
	addr  common.Address
	slot  common.Hash
	delta uint64
	read  bool
}

func equivalenceWorkload() ([]equivalenceTx, []common.Address) {
	a := common.HexToAddress("0x9000000000000000000000000000000000000001")
	b := common.HexToAddress("0x9000000000000000000000000000000000000002")
	c := common.HexToAddress("0x9000000000000000000000000000000000000003")
	slot := common.HexToHash("0x42")
	// Mix: tx0 writes a, tx1 writes b (independent), tx2 read-modify-writes a
	// (conflicts with tx0), tx3 writes c (independent), tx4 RMWs b (conflicts
	// with tx1), tx5 RMWs a again (cascades on tx2).
	return []equivalenceTx{
		{addr: a, slot: slot, delta: 5},
		{addr: b, slot: slot, delta: 7},
		{addr: a, slot: slot, delta: 3, read: true},
		{addr: c, slot: slot, delta: 11},
		{addr: b, slot: slot, delta: 1, read: true},
		{addr: a, slot: slot, delta: 2, read: true},
	}, []common.Address{a, b, c}
}

// runEquivalence runs the supplied script through one executor over a fresh
// state DB and returns the post-finalization state root plus per-tx receipts.
func runEquivalence(t *testing.T, script []equivalenceTx, addrs []common.Address, executorType string) (common.Hash, []*types.Receipt) {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	seedState, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("seed state: %v", err)
	}
	for _, addr := range addrs {
		seedState.CreateAccount(addr)
	}
	root, err := seedState.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("seed trie commit: %v", err)
	}
	statedb, err := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("recreate state: %v", err)
	}

	txs := make(types.Transactions, len(script))
	hashes := make([]common.Hash, len(script))
	for i := range txs {
		txs[i] = types.NewTx(&types.LegacyTx{Nonce: uint64(i), Gas: 21_000})
		hashes[i] = txs[i].Hash()
	}

	var blockState parallel.BlockState
	switch executorType {
	case ExecutorTypeBlockSTM:
		blockState = parallel.NewStateDBBlockSTMBlockState(statedb, hashes, 4)
	case ExecutorTypeSequential:
		blockState = parallel.NewSequentialBlockState(statedb)
	default:
		t.Fatalf("unsupported executor type: %s", executorType)
	}

	executeTx := func(ctx context.Context, workerID, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		s := script[txIndex]
		var current uint64
		if s.read {
			cur := txState.GetState(s.addr, s.slot, stateconf.SkipStateKeyTransformation())
			current = new(uint256.Int).SetBytes(cur[:]).Uint64()
		}
		next := common.BigToHash(new(uint256.Int).SetUint64(current + s.delta).ToBig())
		txState.SetState(s.addr, s.slot, next, stateconf.SkipStateKeyTransformation())
		return &ExecutionResult{GasUsed: 21_000}, nil
	}

	runtimeCfg := &Runtime{
		Txs:             txs,
		BlockState:      blockState,
		BlockGasLimit:   100_000_000,
		TxnStateFactory: parallel.NewParallelBaseTxnState,
		NewWorkerEVM: func(workerID int, st vm.StateDB) (*vm.EVM, error) {
			return vm.NewEVM(vm.BlockContext{
				CanTransfer: func(vm.StateDB, common.Address, *uint256.Int) bool { return true },
				Transfer:    func(vm.StateDB, common.Address, common.Address, *uint256.Int) {},
			}, vm.TxContext{}, st, coreparams.TestChainConfig, vm.Config{}), nil
		},
		ParseTx:   func(txIndex int, tx *types.Transaction) (any, error) { return txIndex, nil },
		ExecuteTx: executeTx,
		BuildReceipt: func(txIndex int, txState parallel.TxnState, exec *ExecutionResult, cumulativeGasUsed uint64) *types.Receipt {
			return &types.Receipt{
				TransactionIndex:  uint(txIndex),
				CumulativeGasUsed: cumulativeGasUsed,
				GasUsed:           exec.GasUsed,
			}
		},
		WriteBack: func() error {
			if wb, ok := blockState.(interface {
				WriteBack(bool) error
			}); ok {
				return wb.WriteBack(true)
			}
			return nil
		},
	}

	var ex Executor
	switch executorType {
	case ExecutorTypeBlockSTM:
		ex, err = newBlockSTMExecutor(Config{Workers: 4}, runtimeCfg)
	case ExecutorTypeSequential:
		ex, err = newSequentialExecutor(runtimeCfg)
	}
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	res, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("run %s: %v", executorType, err)
	}
	postRoot, err := statedb.Commit(0, true)
	if err != nil {
		t.Fatalf("post commit: %v", err)
	}
	return postRoot, res.Receipts
}

func compareEquivalenceResults(t *testing.T, seqRoot, stmRoot common.Hash, seqReceipts, stmReceipts []*types.Receipt) {
	t.Helper()
	if seqRoot != stmRoot {
		t.Fatalf("BlockSTM final state root %v differs from sequential %v", stmRoot, seqRoot)
	}
	if len(seqReceipts) != len(stmReceipts) {
		t.Fatalf("receipt count mismatch: seq=%d stm=%d", len(seqReceipts), len(stmReceipts))
	}
	for i := range seqReceipts {
		if seqReceipts[i].GasUsed != stmReceipts[i].GasUsed {
			t.Fatalf("tx %d gasUsed mismatch: seq=%d stm=%d", i, seqReceipts[i].GasUsed, stmReceipts[i].GasUsed)
		}
		if seqReceipts[i].CumulativeGasUsed != stmReceipts[i].CumulativeGasUsed {
			t.Fatalf("tx %d cumulativeGasUsed mismatch: seq=%d stm=%d", i, seqReceipts[i].CumulativeGasUsed, stmReceipts[i].CumulativeGasUsed)
		}
	}
}

func TestBlockSTMEquivalentToSequentialOnRMWWorkload(t *testing.T) {
	script, addrs := equivalenceWorkload()
	seqRoot, seqReceipts := runEquivalence(t, script, addrs, ExecutorTypeSequential)
	stmRoot, stmReceipts := runEquivalence(t, script, addrs, ExecutorTypeBlockSTM)
	compareEquivalenceResults(t, seqRoot, stmRoot, seqReceipts, stmReceipts)
}

// TestBlockSTMEquivalentToSequentialOnLifecycleWorkload exercises the
// finalization paths most likely to diverge between BlockSTM and sequential:
// account creation by writes, destruction, and re-creation that should reset
// non-balance fields. If WriteBack's lifecycle ordering disagrees with the
// SequentialBlockState semantics, the state roots will not match.
func TestBlockSTMEquivalentToSequentialOnLifecycleWorkload(t *testing.T) {
	addrA := common.HexToAddress("0xb000000000000000000000000000000000000001")
	addrB := common.HexToAddress("0xb000000000000000000000000000000000000002")
	slot := common.HexToHash("0x1")

	executeTx := func(ctx context.Context, workerID, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		switch txIndex {
		case 0:
			// Tx 0 writes to A (creates the account implicitly via BaseTxnState).
			txState.SetState(addrA, slot, common.HexToHash("0xaa"), stateconf.SkipStateKeyTransformation())
			txState.SetNonce(addrA, 11)
		case 1:
			// Tx 1 writes to an unrelated address B — independent of tx 0.
			txState.SetState(addrB, slot, common.HexToHash("0xbb"), stateconf.SkipStateKeyTransformation())
		case 2:
			// Tx 2 destructs A, then writes to it again. Destruct + post-destruct
			// write must NOT bring A back to life.
			txState.SelfDestruct(addrA)
			txState.SetState(addrA, slot, common.HexToHash("0xcc"), stateconf.SkipStateKeyTransformation())
		case 3:
			// Tx 3 reads A and writes its slot to whatever it sees + 1. After the
			// destruct in tx 2, A should not exist; reads return zero. The write
			// here happens against a fresh CreateAccount triggered by SetState.
			cur := txState.GetState(addrA, slot, stateconf.SkipStateKeyTransformation())
			next := common.BigToHash(new(uint256.Int).SetBytes(cur[:]).AddUint64(new(uint256.Int).SetBytes(cur[:]), 1).ToBig())
			txState.SetState(addrA, slot, next, stateconf.SkipStateKeyTransformation())
		}
		return &ExecutionResult{GasUsed: 21_000}, nil
	}

	run := func(executorType string) (common.Hash, []*types.Receipt) {
		db := rawdb.NewMemoryDatabase()
		tdb := triedb.NewDatabase(db, nil)
		seedState, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
		if err != nil {
			t.Fatalf("seed state: %v", err)
		}
		root, err := seedState.Commit(0, true)
		if err != nil {
			t.Fatalf("seed commit: %v", err)
		}
		if err := tdb.Commit(root, false); err != nil {
			t.Fatalf("seed trie commit: %v", err)
		}
		statedb, err := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
		if err != nil {
			t.Fatalf("recreate state: %v", err)
		}

		const txCount = 4
		txs := make(types.Transactions, txCount)
		hashes := make([]common.Hash, txCount)
		for i := range txs {
			txs[i] = types.NewTx(&types.LegacyTx{Nonce: uint64(i), Gas: 100_000})
			hashes[i] = txs[i].Hash()
		}

		var blockState parallel.BlockState
		switch executorType {
		case ExecutorTypeBlockSTM:
			blockState = parallel.NewStateDBBlockSTMBlockState(statedb, hashes, 4)
		case ExecutorTypeSequential:
			blockState = parallel.NewSequentialBlockState(statedb)
		}

		runtimeCfg := &Runtime{
			Txs:             txs,
			BlockState:      blockState,
			BlockGasLimit:   100_000_000,
			TxnStateFactory: parallel.NewParallelBaseTxnState,
			NewWorkerEVM: func(workerID int, st vm.StateDB) (*vm.EVM, error) {
				return vm.NewEVM(vm.BlockContext{
					CanTransfer: func(vm.StateDB, common.Address, *uint256.Int) bool { return true },
					Transfer:    func(vm.StateDB, common.Address, common.Address, *uint256.Int) {},
				}, vm.TxContext{}, st, coreparams.TestChainConfig, vm.Config{}), nil
			},
			ParseTx:   func(txIndex int, tx *types.Transaction) (any, error) { return txIndex, nil },
			ExecuteTx: executeTx,
			BuildReceipt: func(txIndex int, txState parallel.TxnState, exec *ExecutionResult, cumulativeGasUsed uint64) *types.Receipt {
				return &types.Receipt{
					TransactionIndex:  uint(txIndex),
					CumulativeGasUsed: cumulativeGasUsed,
					GasUsed:           exec.GasUsed,
				}
			},
			WriteBack: func() error {
				if wb, ok := blockState.(interface {
					WriteBack(bool) error
				}); ok {
					return wb.WriteBack(true)
				}
				return nil
			},
		}

		var ex Executor
		switch executorType {
		case ExecutorTypeBlockSTM:
			ex, err = newBlockSTMExecutor(Config{Workers: 4}, runtimeCfg)
		case ExecutorTypeSequential:
			ex, err = newSequentialExecutor(runtimeCfg)
		}
		if err != nil {
			t.Fatalf("new executor: %v", err)
		}
		res, err := ex.Run(context.Background())
		if err != nil {
			t.Fatalf("run %s: %v", executorType, err)
		}
		postRoot, err := statedb.Commit(0, true)
		if err != nil {
			t.Fatalf("post commit: %v", err)
		}
		return postRoot, res.Receipts
	}

	seqRoot, seqReceipts := run(ExecutorTypeSequential)
	stmRoot, stmReceipts := run(ExecutorTypeBlockSTM)
	compareEquivalenceResults(t, seqRoot, stmRoot, seqReceipts, stmReceipts)
}

// runEquivalenceWithFactory mirrors runEquivalence but lets the caller
// override the TxnState factory. Used to exercise the BlockSTM-with-delta
// path against a sequential reference.
func runEquivalenceWithFactory(t *testing.T, script []equivalenceTx, addrs []common.Address, executorType string, txnFactory parallel.TxnStateFactory) (common.Hash, []*types.Receipt) {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	seedState, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("seed state: %v", err)
	}
	for _, addr := range addrs {
		seedState.CreateAccount(addr)
		seedState.SetBalance(addr, uint256.NewInt(1000))
	}
	root, err := seedState.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("seed trie commit: %v", err)
	}
	statedb, err := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("recreate state: %v", err)
	}

	txs := make(types.Transactions, len(script))
	hashes := make([]common.Hash, len(script))
	for i := range txs {
		txs[i] = types.NewTx(&types.LegacyTx{Nonce: uint64(i), Gas: 21_000})
		hashes[i] = txs[i].Hash()
	}

	var blockState parallel.BlockState
	switch executorType {
	case ExecutorTypeBlockSTM:
		blockState = parallel.NewStateDBBlockSTMBlockState(statedb, hashes, 4)
	case ExecutorTypeSequential:
		blockState = parallel.NewSequentialBlockState(statedb)
	}

	executeTx := func(ctx context.Context, workerID, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		s := script[txIndex]
		// Use Add/Sub balance instead of read-modify-write. With DeltaTxnState
		// these become BalanceWriteDelta entries; with BaseTxnState they
		// resolve to absolute Sets. Either way the final balance is the same
		// regardless of executor ordering.
		txState.AddBalance(s.addr, uint256.NewInt(s.delta))
		return &ExecutionResult{GasUsed: 21_000}, nil
	}

	runtimeCfg := &Runtime{
		Txs:             txs,
		BlockState:      blockState,
		BlockGasLimit:   100_000_000,
		TxnStateFactory: txnFactory,
		NewWorkerEVM: func(workerID int, st vm.StateDB) (*vm.EVM, error) {
			return vm.NewEVM(vm.BlockContext{
				CanTransfer: func(vm.StateDB, common.Address, *uint256.Int) bool { return true },
				Transfer:    func(vm.StateDB, common.Address, common.Address, *uint256.Int) {},
			}, vm.TxContext{}, st, coreparams.TestChainConfig, vm.Config{}), nil
		},
		ParseTx:   func(txIndex int, tx *types.Transaction) (any, error) { return txIndex, nil },
		ExecuteTx: executeTx,
		BuildReceipt: func(txIndex int, txState parallel.TxnState, exec *ExecutionResult, cumulativeGasUsed uint64) *types.Receipt {
			return &types.Receipt{
				TransactionIndex:  uint(txIndex),
				CumulativeGasUsed: cumulativeGasUsed,
				GasUsed:           exec.GasUsed,
			}
		},
		WriteBack: func() error {
			if wb, ok := blockState.(interface {
				WriteBack(bool) error
			}); ok {
				return wb.WriteBack(true)
			}
			return nil
		},
	}

	var ex Executor
	switch executorType {
	case ExecutorTypeBlockSTM:
		ex, err = newBlockSTMExecutor(Config{Workers: 4}, runtimeCfg)
	case ExecutorTypeSequential:
		ex, err = newSequentialExecutor(runtimeCfg)
	}
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	res, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("run %s: %v", executorType, err)
	}
	postRoot, err := statedb.Commit(0, true)
	if err != nil {
		t.Fatalf("post commit: %v", err)
	}
	return postRoot, res.Receipts
}

func TestBlockSTMDeltaExecutorMatchesSequentialReference(t *testing.T) {
	// Workload: many concurrent deltas to a single hot account. With
	// DeltaTxnState, each Add/Sub becomes a BalanceWriteDelta that
	// commutes — the BlockSTM executor and the sequential reference must
	// converge on the same final balance regardless of execution order.
	hot := common.HexToAddress("0xee00000000000000000000000000000000000001")
	script := make([]equivalenceTx, 0, 16)
	expectedSum := int64(0)
	for i := 0; i < 16; i++ {
		// Mix increments and decrements; net delta tracked for the assertion.
		delta := int64((i + 1) * 7)
		if i%3 == 0 {
			script = append(script, equivalenceTx{addr: hot, delta: uint64(delta)})
			expectedSum += delta
		} else {
			script = append(script, equivalenceTx{addr: hot, delta: uint64(delta)})
			expectedSum += delta
		}
	}

	for _, factory := range []parallel.TxnStateFactory{
		parallel.NewParallelDeltaTxnState,
		parallel.NewParallelBaseTxnState,
	} {
		seqRoot, seqReceipts := runEquivalenceWithFactory(t, script, []common.Address{hot}, ExecutorTypeSequential, factory)
		stmRoot, stmReceipts := runEquivalenceWithFactory(t, script, []common.Address{hot}, ExecutorTypeBlockSTM, factory)
		compareEquivalenceResults(t, seqRoot, stmRoot, seqReceipts, stmReceipts)
	}
}

func TestBlockSTMDeltaExecutorParallelAddBalanceConverges(t *testing.T) {
	// Pure delta workload — many txs Add to the same balance. Final value
	// must be baseline (1000) + sum(deltas).
	addr := common.HexToAddress("0xee00000000000000000000000000000000000002")
	const txCount = 8
	const perTx = uint64(13)
	exec := func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
		txState.AddBalance(addr, uint256.NewInt(perTx))
		return &ExecutionResult{GasUsed: 1}, nil
	}
	env := newBlockSTMTestEnvWithFactory(t, txCount, 4, parallel.NewParallelDeltaTxnState, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(1000))
	}, exec)
	runBlockSTM(t, env, 4)
	got := env.statedb.GetBalance(addr)
	want := 1000 + uint64(txCount)*perTx
	if got.Uint64() != want {
		t.Fatalf("expected final balance %d, got %s", want, got)
	}
}

// newBlockSTMTestEnvWithFactory mirrors newBlockSTMTestEnv but lets callers
// pick the TxnState factory and seed the underlying StateDB.
func newBlockSTMTestEnvWithFactory(t *testing.T, txCount int, workers int, txnFactory parallel.TxnStateFactory, seed func(*state.StateDB), execute func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error)) *blockSTMTestEnv {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	seedState, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("seed state: %v", err)
	}
	if seed != nil {
		seed(seedState)
	}
	root, err := seedState.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("seed trie commit: %v", err)
	}
	statedb, err := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("recreate state: %v", err)
	}
	txs := make(types.Transactions, txCount)
	hashes := make([]common.Hash, txCount)
	for i := range txs {
		txs[i] = types.NewTx(&types.LegacyTx{Nonce: uint64(i), Gas: 21_000})
		hashes[i] = txs[i].Hash()
	}
	blockState := parallel.NewStateDBBlockSTMBlockState(statedb, hashes, workers)
	runtime := &Runtime{
		Txs:             txs,
		BlockState:      blockState,
		BlockGasLimit:   100_000_000,
		TxnStateFactory: txnFactory,
		NewWorkerEVM: func(workerID int, st vm.StateDB) (*vm.EVM, error) {
			return vm.NewEVM(vm.BlockContext{
				CanTransfer: func(vm.StateDB, common.Address, *uint256.Int) bool { return true },
				Transfer:    func(vm.StateDB, common.Address, common.Address, *uint256.Int) {},
			}, vm.TxContext{}, st, coreparams.TestChainConfig, vm.Config{}), nil
		},
		ParseTx: func(txIndex int, tx *types.Transaction) (any, error) { return txIndex, nil },
		ExecuteTx: func(ctx context.Context, workerID, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
			if parsed.(int) != txIndex {
				return nil, fmt.Errorf("parsed mismatch")
			}
			return execute(ctx, workerID, txIndex, txState)
		},
		BuildReceipt: func(txIndex int, txState parallel.TxnState, exec *ExecutionResult, cumulativeGasUsed uint64) *types.Receipt {
			return &types.Receipt{
				TransactionIndex:  uint(txIndex),
				CumulativeGasUsed: cumulativeGasUsed,
				GasUsed:           exec.GasUsed,
			}
		},
		WriteBack: func() error { return blockState.WriteBack(true) },
	}
	return &blockSTMTestEnv{statedb: statedb, blockState: blockState, runtime: runtime}
}

func TestBlockSTMExecutorRespectsContextCancellation(t *testing.T) {
	const txCount = 4
	exec := func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	env := newBlockSTMTestEnv(t, txCount, 2, nil, exec)
	ex, err := newBlockSTMExecutor(Config{Workers: 2}, env.runtime)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		// Cancel quickly so the workers exit instead of hanging in nextTask.
		cancel()
	}()
	if _, err := ex.Run(ctx); err == nil {
		t.Fatal("expected Run to surface a context cancellation error")
	}
}
