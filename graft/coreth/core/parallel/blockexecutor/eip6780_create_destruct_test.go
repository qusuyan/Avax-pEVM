package blockexecutor

import (
	"context"
	"fmt"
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

// TestEIP6780CreateDestructVisibility pins the cross-store invariant that a
// contract created AND self-destructed in one transaction (EIP-6780,
// lifecycleCreatedAndDestructed) is deleted, so a LATER transaction in the same
// block reads it as empty (no code). Repacking co-locates such a create+destruct
// and a later read of the same address into one block, which is where the
// last-writer-wins (seq-validate) and BlockSTM stores historically disagreed:
// LWW/MVCC deleted (matching the canonical serial executor), while BlockSTM kept
// the code visible. All parallel stores must agree with the canonical result
// (empty), i.e. tx1's gas must not include the "code present" surcharge.
func TestEIP6780CreateDestructVisibility(t *testing.T) {
	const codePresentSurcharge = 1000
	for _, workers := range []int{1, 4} {
		for _, store := range []string{ExecutorTypeBlockSTM, ExecutorTypeSequentialValidate, ExecutorTypeSequentialValidateMVCC} {
			t.Run(store, func(t *testing.T) {
				gas := runCreateDestructScenario(t, store, workers, codePresentSurcharge)
				if gas != 21_000 {
					t.Fatalf("%s (workers=%d): tx1 observed the created+self-destructed contract as still having code "+
						"(gas=%d, want 21000). The destruct must be visible to later txs in the block.", store, workers, gas)
				}
			})
		}
	}
}

// runCreateDestructScenario runs a 2-tx block: tx0 creates contract C, gives it
// code, and self-destructs it (same tx); tx1 reads C's code size and charges a
// surcharge iff the code is non-empty. Returns tx1's committed GasUsed.
func runCreateDestructScenario(t *testing.T, executorType string, workers int, surcharge uint64) uint64 {
	t.Helper()
	contract := common.HexToAddress("0x00000000000000000000000000000000c0FFee00")
	contractCode := []byte{0x60, 0x00, 0x60, 0x00, 0xf3} // arbitrary non-empty runtime code

	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	root := types.EmptyRootHash
	statedb, err := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("new state: %v", err)
	}

	txs := make(types.Transactions, 2)
	hashes := make([]common.Hash, 2)
	for i := range txs {
		txs[i] = types.NewTx(&types.LegacyTx{Nonce: uint64(i), Gas: 1_000_000})
		hashes[i] = txs[i].Hash()
	}

	var blockState parallel.BlockState
	switch executorType {
	case ExecutorTypeBlockSTM:
		blockState = parallel.NewStateDBBlockSTMBlockState(statedb, hashes, workers)
	case ExecutorTypeSequentialValidate, ExecutorTypeSequentialValidateMVCC:
		if executorType == ExecutorTypeSequentialValidateMVCC {
			blockState = parallel.NewStateDBMVCCBlockState(statedb, hashes, workers)
		} else {
			blockState = parallel.NewStateDBLastWriterBlockState(statedb, hashes, workers)
		}
	default:
		t.Fatalf("unsupported executor %q", executorType)
	}

	exec := func(_ context.Context, _ int, txIndex int, _ any, txState parallel.TxnState, _ *vm.EVM, _ uint64) (*ExecutionResult, error) {
		if txIndex == 0 {
			// Create the contract, give it code, then self-destruct in the same tx.
			// CreateAccount sets lifecycle=Created so Selfdestruct6780 takes effect,
			// yielding lifecycleCreatedAndDestructed.
			txState.CreateAccount(contract)
			txState.SetNonce(contract, 1)
			txState.SetCode(contract, contractCode)
			txState.Selfdestruct6780(contract)
			return &ExecutionResult{GasUsed: 50_000}, nil
		}
		// tx1: read the (deleted) contract's code from block state.
		gas := uint64(21_000)
		if txState.GetCodeSize(contract) > 0 {
			gas += surcharge
		}
		return &ExecutionResult{GasUsed: gas}, nil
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
	default:
		ex, err = newSequentialValidateExecutor(Config{Workers: workers}, runtimeCfg)
	}
	if err != nil {
		t.Fatalf("new %s executor: %v", executorType, err)
	}
	res, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("run %s: %v", executorType, err)
	}
	if len(res.Receipts) != 2 || res.Receipts[1] == nil {
		t.Fatalf("%s: missing receipts: %+v", executorType, res.Receipts)
	}
	return res.Receipts[1].GasUsed
}

// TestEIP6780RecreateDoesNotResurrectStorage covers a contract that is
// created and self-destructed in one transaction (so EIP-6780 deletes it)
// and then re-created at the same address by a later transaction, as CREATE2
// allows. Tx 0 creates C, writes slot S and self-destructs C; tx 1 re-creates
// C without writing S; tx 2 reads S and copies it to a sink slot. In the
// canonical state S is zero after the re-creation, so every executor must
// match serial execution on the canonical StateDB: tx 2 reads zero, and the
// receipts and the state root agree.
func TestEIP6780RecreateDoesNotResurrectStorage(t *testing.T) {
	want := runRecreateScenario(t, recreateReference, 1, parallel.NewParallelBaseTxnState)
	if want.observed != (common.Hash{}) {
		t.Fatalf("reference: tx 2 read %v from the re-created contract, want zero", want.observed)
	}
	type txnStateCase struct {
		name    string
		factory parallel.TxnStateFactory
	}
	txnStates := []txnStateCase{
		{"base", parallel.NewParallelBaseTxnState},
		{"delta", parallel.NewParallelDeltaTxnState},
	}
	for _, tc := range []struct {
		name         string
		executorType string
		workers      []int
	}{
		{"serial", ExecutorTypeSequential, []int{1}},
		{"occ", ExecutorTypeSequentialValidate, []int{1, 2, 4}},
		{"rapidlane", ExecutorTypeBlockSTM, []int{1, 2, 4}},
		{"rota-occ", ExecutorTypeDeterministic, []int{1, 2, 4}},
		{"rota-block-stm", ExecutorTypeDeterministicBlockSTM, []int{1, 2, 4}},
		{"rota-prebuilt", ExecutorTypeDeterministicPrebuilt, []int{1}},
	} {
		for _, workers := range tc.workers {
			for _, ts := range txnStates {
				t.Run(fmt.Sprintf("%s/workers=%d/%s", tc.name, workers, ts.name), func(t *testing.T) {
					got := runRecreateScenario(t, tc.executorType, workers, ts.factory)
					if got.observed != want.observed {
						t.Errorf("tx 2 read %v from the re-created contract's slot, want %v (serial)", got.observed, want.observed)
					}
					if fmt.Sprint(got.gasUsed) != fmt.Sprint(want.gasUsed) {
						t.Errorf("receipt gas %v, want %v (serial)", got.gasUsed, want.gasUsed)
					}
					if got.root != want.root {
						t.Errorf("state root %v, want %v (serial)", got.root, want.root)
					}
				})
			}
		}
	}
}

// recreateReference runs the scenario on the sequential executor over the
// canonical StateDB (SequentialBlockState), the reference result.
const recreateReference = "reference"

type recreateScenarioResult struct {
	observed common.Hash // the value tx 2 read from slot S, copied to the sink
	gasUsed  []uint64
	root     common.Hash
}

func runRecreateScenario(t *testing.T, executorType string, workers int, txnStateFactory parallel.TxnStateFactory) recreateScenarioResult {
	t.Helper()
	contract := common.HexToAddress("0x00000000000000000000000000000000c0FFee01")
	sink := common.HexToAddress("0x0000000000000000000000000000000000005151")
	slot := common.HexToHash("0x07")
	sinkSlot := common.HexToHash("0x01")

	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	seedState, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("seed state: %v", err)
	}
	seedState.CreateAccount(sink)
	seedState.SetNonce(sink, 1)
	root, err := seedState.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("seed trie commit: %v", err)
	}
	statedb, err := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("reopen state: %v", err)
	}

	const txCount = 3
	txs := make(types.Transactions, txCount)
	hashes := make([]common.Hash, txCount)
	for i := range txs {
		txs[i] = types.NewTx(&types.LegacyTx{Nonce: uint64(i), Gas: 1_000_000})
		hashes[i] = txs[i].Hash()
	}

	var blockState parallel.BlockState
	switch executorType {
	case recreateReference:
		blockState = parallel.NewSequentialBlockState(statedb)
	case ExecutorTypeSequential:
		blockState = parallel.NewStateDBLastWriterBlockState(statedb, hashes, 1)
	case ExecutorTypeSequentialValidate:
		blockState = parallel.NewStateDBLastWriterBlockState(statedb, hashes, workers)
	case ExecutorTypeBlockSTM:
		blockState = parallel.NewStateDBBlockSTMBlockState(statedb, hashes, workers)
	case ExecutorTypeDeterministic, ExecutorTypeDeterministicPrebuilt:
		blockState = parallel.NewStateDBMVCCBlockState(statedb, hashes, workers)
	case ExecutorTypeDeterministicBlockSTM:
		blockState = parallel.NewStateDBDeterministicBlockSTMBlockState(statedb, hashes, workers)
	default:
		t.Fatalf("unsupported executor %q", executorType)
	}

	executeTx := func(_ context.Context, _ int, txIndex int, _ any, txState parallel.TxnState, _ *vm.EVM, _ uint64) (*ExecutionResult, error) {
		switch txIndex {
		case 0:
			// CREATE2 deploys C with init code that writes S and then
			// self-destructs: C is created and destructed in one transaction.
			txState.CreateAccount(contract)
			txState.SetNonce(contract, 1)
			txState.SetCode(contract, []byte{0x60, 0x01})
			txState.SetState(contract, slot, common.HexToHash("0xaa"), stateconf.SkipStateKeyTransformation())
			txState.Selfdestruct6780(contract)
			return &ExecutionResult{GasUsed: 50_000}, nil
		case 1:
			// CREATE2 re-creates C at the same address, after the collision
			// check the EVM makes on its nonce and code; this time the init
			// code leaves S alone.
			if txState.GetNonce(contract) != 0 || txState.GetCodeSize(contract) != 0 {
				return &ExecutionResult{Err: fmt.Errorf("contract address collision")}, nil
			}
			txState.CreateAccount(contract)
			txState.SetNonce(contract, 1)
			txState.SetCode(contract, []byte{0x60, 0x02})
			return &ExecutionResult{GasUsed: 40_000}, nil
		default:
			// Read S of the re-created C and copy it to the sink; a non-zero
			// value also costs more gas, so the receipts show it.
			v := txState.GetState(contract, slot, stateconf.SkipStateKeyTransformation())
			txState.SetState(sink, sinkSlot, v, stateconf.SkipStateKeyTransformation())
			gas := uint64(21_000)
			if v != (common.Hash{}) {
				gas += 5_000
			}
			return &ExecutionResult{GasUsed: gas}, nil
		}
	}

	runtimeCfg := &Runtime{
		Txs:             txs,
		BlockState:      blockState,
		BlockGasLimit:   1_000_000_000,
		TxnStateFactory: txnStateFactory,
		NewWorkerEVM: func(_ int, st vm.StateDB) (*vm.EVM, error) {
			return vm.NewEVM(vm.BlockContext{
				CanTransfer: func(vm.StateDB, common.Address, *uint256.Int) bool { return true },
				Transfer:    func(vm.StateDB, common.Address, common.Address, *uint256.Int) {},
			}, vm.TxContext{}, st, coreparams.TestChainConfig, vm.Config{}), nil
		},
		ParseTx:   func(txIndex int, _ *types.Transaction) (any, error) { return txIndex, nil },
		ExecuteTx: executeTx,
		BuildReceipt: func(txIndex int, _ parallel.TxnState, e *ExecutionResult, cumulativeGasUsed uint64) *types.Receipt {
			return &types.Receipt{TransactionIndex: uint(txIndex), CumulativeGasUsed: cumulativeGasUsed, GasUsed: e.GasUsed}
		},
		WriteBack: func() error { return blockState.WriteBack(true) },
	}

	var ex Executor
	switch executorType {
	case recreateReference, ExecutorTypeSequential:
		ex, err = newSequentialExecutor(runtimeCfg)
	case ExecutorTypeSequentialValidate:
		ex, err = newSequentialValidateExecutor(Config{Workers: workers}, runtimeCfg)
	case ExecutorTypeBlockSTM:
		ex, err = newBlockSTMExecutor(Config{Workers: workers}, runtimeCfg)
	case ExecutorTypeDeterministic:
		ex, err = newDeterministicTestExecutor(Config{Workers: workers}, runtimeCfg)
	case ExecutorTypeDeterministicBlockSTM:
		ex, err = newDeterministicBlockSTMExecutor(Config{Workers: workers}, runtimeCfg)
	case ExecutorTypeDeterministicPrebuilt:
		// One worker; the gaps between scheduled starts leave room for every
		// task, so each task starts at its scheduled gas.
		if workers != 1 {
			t.Fatalf("the prebuilt schedule here is for one worker, got %d", workers)
		}
		schedule := &Schedule{Txs: make([]TxPlacement, txCount)}
		for i := range schedule.Txs {
			start := uint64(i) * 200_000
			schedule.Txs[i] = TxPlacement{
				Execute:  TaskSlot{Gas: start, WorkerID: 0},
				Validate: TaskSlot{Gas: start + 100_000, WorkerID: 0},
			}
		}
		ex, err = newPrebuiltScheduleExecutor(Config{Workers: workers}, runtimeCfg, schedule)
	}
	if err != nil {
		t.Fatalf("new %s executor: %v", executorType, err)
	}
	res, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("run %s: %v", executorType, err)
	}
	if len(res.Receipts) != txCount {
		t.Fatalf("%s: %d receipts, want %d", executorType, len(res.Receipts), txCount)
	}
	result := recreateScenarioResult{
		observed: statedb.GetState(sink, sinkSlot, stateconf.SkipStateKeyTransformation()),
		root:     statedb.IntermediateRoot(true),
	}
	for _, receipt := range res.Receipts {
		result.gasUsed = append(result.gasUsed, receipt.GasUsed)
	}
	return result
}
