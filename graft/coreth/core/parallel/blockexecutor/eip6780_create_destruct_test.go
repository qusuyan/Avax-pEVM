package blockexecutor

import (
	"context"
	"math/big"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	coreparams "github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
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
		rules := coreparams.TestChainConfig.Rules(big.NewInt(0), false, 0)
		pricer, perr := parallel.NewDefaultStateAccessGasPricer(rules)
		if perr != nil {
			t.Fatalf("gas pricer: %v", perr)
		}
		if executorType == ExecutorTypeSequentialValidateMVCC {
			blockState = parallel.NewStateDBMVCCBlockState(statedb, hashes, workers, pricer)
		} else {
			blockState = parallel.NewStateDBLastWriterBlockState(statedb, hashes, workers, pricer)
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
