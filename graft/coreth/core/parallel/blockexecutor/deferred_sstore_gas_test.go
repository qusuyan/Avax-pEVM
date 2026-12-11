package blockexecutor

import (
	"context"
	"errors"
	"math/big"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	coreparams "github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	ethparams "github.com/ava-labs/libevm/params"
	"github.com/ava-labs/libevm/triedb"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
)

// The transactions in these tests call one of three contracts through the real
// interpreter, so that SSTORE gas is accounted for by the worker EVM itself.
var (
	sstoreTestCaller = common.HexToAddress("0x00000000000000000000000000000000000000ca")

	// sstoreTestSetContract stores 1 in the slot named by its 32-byte input, a
	// fresh slot for every transaction:
	//
	//	PUSH1 1, PUSH1 0, CALLDATALOAD, SSTORE, STOP
	sstoreTestSetContract = common.HexToAddress("0x000000000000000000000000000000000000c0de")
	sstoreTestSetCode     = []byte{0x60, 0x01, 0x60, 0x00, 0x35, 0x55, 0x00}

	// sstoreTestCounterContract increments slot 0, which every transaction
	// therefore both reads and writes:
	//
	//	PUSH1 0, SLOAD, PUSH1 1, ADD, PUSH1 0, SSTORE, STOP
	sstoreTestCounterContract = common.HexToAddress("0x00000000000000000000000000000000000c0c0a")
	sstoreTestCounterCode     = []byte{0x60, 0x00, 0x54, 0x60, 0x01, 0x01, 0x60, 0x00, 0x55, 0x00}

	// sstoreTestDoubleSetContract stores 1 in two fresh slots, the one named by
	// its input and the one named by the input's complement, so that a
	// transaction defers more gas than its clock advances by:
	//
	//	PUSH1 1, PUSH1 0, CALLDATALOAD, SSTORE,
	//	PUSH1 1, PUSH1 0, CALLDATALOAD, NOT, SSTORE, STOP
	sstoreTestDoubleSetContract = common.HexToAddress("0x000000000000000000000000000000000000d0b1")
	sstoreTestDoubleSetCode     = []byte{0x60, 0x01, 0x60, 0x00, 0x35, 0x55, 0x60, 0x01, 0x60, 0x00, 0x35, 0x19, 0x55, 0x00}

	// logTestContract emits a LOG1 of 32 bytes of memory and writes no storage,
	// so that all of what a transaction to it defers is LOG gas:
	//
	//	PUSH1 0xaa (topic), PUSH1 32 (size), PUSH1 0 (offset), LOG1, STOP
	logTestContract = common.HexToAddress("0x000000000000000000000000000000000000106a")
	logTestCode     = []byte{0x60, 0xaa, 0x60, 0x20, 0x60, 0x00, 0xa1, 0x00}
)

const (
	sstoreTestTxGasLimit = uint64(100_000)
	// What a worker must have left to start executing a transaction, in the
	// executors that split gas cost: room for the transaction's whole gas
	// limit, after the execution pre-charge that executeTx puts on the
	// worker's clock first.
	sstoreTestAdmissionGas = parallel.IntrinsicBaseClockGas + sstoreTestTxGasLimit

	// How a transaction's intrinsic gas, which is ethparams.TxGas for every
	// transaction here, splits when gas cost is split. Every transaction here
	// calls a contract, and so runs code (see parallel.IntrinsicClockGas).
	sstoreTestIntrinsicClockGas    = parallel.IntrinsicBaseClockGas + parallel.IntrinsicCodeClockGas
	sstoreTestIntrinsicDeferredGas = ethparams.TxGas - sstoreTestIntrinsicClockGas

	// How far an SSTORE advances the clock when gas cost is split, unless its
	// price is less: as far as three SLOADs of its slot would, cold or warm as
	// the slot is.
	sstoreTestColdSStoreClockGas = 3 * ethparams.ColdSloadCostEIP2929
	sstoreTestWarmSStoreClockGas = 3 * ethparams.WarmStorageReadCostEIP2929

	// Costs of one transaction to sstoreTestSetContract. Each cheap opcode costs
	// 3 gas. Setting a cold, empty slot costs 22100: 2100 for accessing it and
	// 20000 for the write.
	sstoreTestSetOpcodeGas = uint64(3 * 3)
	sstoreTestSetSStoreGas = ethparams.ColdSloadCostEIP2929 + ethparams.SstoreSetGasEIP2200
	// What the transaction costs its sender, and so what its receipt reports.
	sstoreTestSetGasUsed = ethparams.TxGas + sstoreTestSetOpcodeGas + sstoreTestSetSStoreGas
	// How that splits when gas cost is split: the slot is cold, so the SSTORE
	// advances the clock by three cold SLOADs, and the rest of its price is
	// deferred, as is most of the intrinsic gas.
	sstoreTestSetSStoreDeferredGas = sstoreTestSetSStoreGas - sstoreTestColdSStoreClockGas
	sstoreTestSetClockGas          = sstoreTestIntrinsicClockGas + sstoreTestSetOpcodeGas + sstoreTestColdSStoreClockGas
	sstoreTestSetDeferredGas       = sstoreTestIntrinsicDeferredGas + sstoreTestSetSStoreDeferredGas

	// The same for one transaction to sstoreTestDoubleSetContract, which has
	// seven cheap opcodes and two such SSTOREs.
	sstoreTestDoubleSetGasUsed     = ethparams.TxGas + 7*3 + 2*sstoreTestSetSStoreGas
	sstoreTestDoubleSetClockGas    = sstoreTestIntrinsicClockGas + 7*3 + 2*sstoreTestColdSStoreClockGas
	sstoreTestDoubleSetDeferredGas = sstoreTestIntrinsicDeferredGas + 2*sstoreTestSetSStoreDeferredGas

	// Costs of a transaction to sstoreTestCounterContract: four cheap opcodes, a
	// cold SLOAD, and an SSTORE to the slot that the SLOAD made warm. An
	// execution that reads the counter as 0 sets an empty slot; one that reads
	// anything else overwrites a non-zero value, which is cheaper. Either
	// SSTORE advances the clock by three warm reads and defers the rest.
	sstoreTestCounterOpcodeGas   = uint64(4*3) + ethparams.ColdSloadCostEIP2929
	sstoreTestCounterFirstSStore = ethparams.SstoreSetGasEIP2200
	sstoreTestCounterLaterSStore = ethparams.SstoreResetGasEIP2200 - ethparams.ColdSloadCostEIP2929

	sstoreTestCounterFirstGasUsed     = ethparams.TxGas + sstoreTestCounterOpcodeGas + sstoreTestCounterFirstSStore
	sstoreTestCounterLaterGasUsed     = ethparams.TxGas + sstoreTestCounterOpcodeGas + sstoreTestCounterLaterSStore
	sstoreTestCounterFirstDeferredGas = sstoreTestIntrinsicDeferredGas + sstoreTestCounterFirstSStore - sstoreTestWarmSStoreClockGas
	sstoreTestCounterLaterDeferredGas = sstoreTestIntrinsicDeferredGas + sstoreTestCounterLaterSStore - sstoreTestWarmSStoreClockGas

	// Costs of a transaction to logTestContract: three PUSH1s and a LOG1 of one
	// word, which expands memory by that word (3 gas).
	logTestMemoryGas = uint64(3)
	logTestLogGas    = logTestMemoryGas + ethparams.LogGas + ethparams.LogTopicGas + 32*ethparams.LogDataGas
	logTestGasUsed   = ethparams.TxGas + 3*3 + logTestLogGas
	// How the LOG1 splits when gas cost is split: the memory expansion plus
	// libevm's calibrated clock gas for building a log (57 per LOG, 3 per topic,
	// 1 per 32-byte word of data) stay on the clock, and the rest is deferred.
	logTestLogClockGas = logTestMemoryGas + 57 + 3 + 1
	logTestClockGas    = sstoreTestIntrinsicClockGas + 3*3 + logTestLogClockGas
	logTestDeferredGas = sstoreTestIntrinsicDeferredGas + logTestLogGas - logTestLogClockGas
)

var errSStoreTestGasLimitReached = errors.New("gas limit reached")

// chargeTestIntrinsicGas charges evm, as the state transition does, for the
// intrinsic gas of a transaction that executeTx has not charged up front. A
// test runtime that calls it gives every transaction an intrinsic gas of
// ethparams.TxGas. Unless evm splits gas cost, executeTx has charged all of
// it; otherwise the rest of its clock gas advances the clock and the remainder
// is deferred.
func chargeTestIntrinsicGas(evm *vm.EVM, runsCode bool) {
	if !evm.SplitsGasCost() {
		return
	}
	clock := parallel.IntrinsicClockGas(ethparams.TxGas, 0, 0, runsCode)
	evm.ConsumeSplitTopLevelGas(ethparams.TxGas-parallel.IntrinsicBaseClockGas, clock-parallel.IntrinsicBaseClockGas)
}

// sstoreTestBlock is a block of transactions that all call the same contract.
type sstoreTestBlock struct {
	txs      types.Transactions
	contract common.Address
	statedb  *state.StateDB
}

func newSStoreTestBlock(t *testing.T, txCount int, contract common.Address) *sstoreTestBlock {
	t.Helper()
	// The executors read pre-block state from the committed trie, so the
	// contracts have to be committed before the block's state is opened.
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	seedState, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	require.NoError(t, err)
	seedState.SetCode(sstoreTestSetContract, sstoreTestSetCode)
	seedState.SetCode(sstoreTestCounterContract, sstoreTestCounterCode)
	seedState.SetCode(sstoreTestDoubleSetContract, sstoreTestDoubleSetCode)
	seedState.SetCode(logTestContract, logTestCode)
	root, err := seedState.Commit(0, true)
	require.NoError(t, err)
	require.NoError(t, tdb.Commit(root, false))
	statedb, err := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	require.NoError(t, err)

	txs := make(types.Transactions, txCount)
	for i := range txs {
		txs[i] = types.NewTx(&types.LegacyTx{Nonce: uint64(i), Gas: sstoreTestTxGasLimit})
	}
	return &sstoreTestBlock{txs: txs, contract: contract, statedb: statedb}
}

func (b *sstoreTestBlock) txHashes() []common.Hash {
	hashes := make([]common.Hash, len(b.txs))
	for i, tx := range b.txs {
		hashes[i] = tx.Hash()
	}
	return hashes
}

// runtime returns a Runtime over the given block state whose ExecuteTx runs
// the transaction's contract call on the worker EVM, as the production
// runtime does, including its gas pool check against the worker's remaining
// gas and the state transition's charge for the intrinsic gas that executeTx
// has not charged.
func (b *sstoreTestBlock) runtime(blockState parallel.BlockState, blockGasLimit uint64) *Runtime {
	rules := coreparams.TestChainConfig.Rules(big.NewInt(0), false, 0)
	return &Runtime{
		Txs:             b.txs,
		BlockState:      blockState,
		BlockGasLimit:   blockGasLimit,
		TxnStateFactory: parallel.NewParallelBaseTxnState,
		NewWorkerEVM: func(_ int, st vm.StateDB) (*vm.EVM, error) {
			return vm.NewEVM(vm.BlockContext{
				CanTransfer: func(vm.StateDB, common.Address, *uint256.Int) bool { return true },
				Transfer:    func(vm.StateDB, common.Address, common.Address, *uint256.Int) {},
				BlockNumber: big.NewInt(0),
			}, vm.TxContext{}, st, coreparams.TestChainConfig, vm.Config{}), nil
		},
		ParseTx: func(txIndex int, _ *types.Transaction) (any, error) { return txIndex, nil },
		ExecuteTx: func(_ context.Context, _ int, txIndex int, _ any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
			if b.txs[txIndex].Gas() > remainingGas {
				return &ExecutionResult{Err: errSStoreTestGasLimitReached}, nil
			}
			evm.Reset(vm.TxContext{}, txState)
			chargeTestIntrinsicGas(evm, true)
			txState.Prepare(rules, sstoreTestCaller, common.Address{}, &b.contract, nil, nil)
			// Each transaction names its own slot; the counter contract ignores it.
			slot := common.BigToHash(big.NewInt(int64(txIndex + 1)))
			callGas := b.txs[txIndex].Gas() - ethparams.TxGas
			_, leftOverGas, err := evm.Call(vm.AccountRef(sstoreTestCaller), b.contract, slot.Bytes(), callGas, new(uint256.Int))
			if err != nil {
				return &ExecutionResult{Err: err}, nil
			}
			return &ExecutionResult{GasUsed: b.txs[txIndex].Gas() - leftOverGas}, nil
		},
		BuildReceipt: func(txIndex int, _ parallel.TxnState, exec *ExecutionResult, cumulativeGasUsed uint64) *types.Receipt {
			return &types.Receipt{TransactionIndex: uint(txIndex), CumulativeGasUsed: cumulativeGasUsed, GasUsed: exec.GasUsed}
		},
		WriteBack: func() error { return blockState.WriteBack(true) },
	}
}

func (b *sstoreTestBlock) mvccRuntime(t *testing.T, workers int, blockGasLimit uint64) *Runtime {
	t.Helper()
	pricer, err := parallel.NewDefaultStateAccessGasPricer(coreparams.TestChainConfig.Rules(big.NewInt(0), false, 0))
	require.NoError(t, err)
	return b.runtime(parallel.NewStateDBMVCCBlockState(b.statedb, b.txHashes(), workers, pricer), blockGasLimit)
}

// sstoreTestWorkerGas sums, over a core's worker EVMs, how far the gas clocks
// advanced and how much gas they deferred.
func sstoreTestWorkerGas(core *executorCore) (clock, deferred uint64) {
	for _, evm := range core.evmByWorker {
		clock += evm.TopLevelGasConsumed()
		deferred += evm.DeferredTopLevelGas()
	}
	return clock, deferred
}

func requireSStoreTestReceipts(t *testing.T, receipts types.Receipts, wantGasUsed ...uint64) {
	t.Helper()
	require.Len(t, receipts, len(wantGasUsed))
	var cumulative uint64
	for i, want := range wantGasUsed {
		cumulative += want
		require.NotNilf(t, receipts[i], "receipt %d", i)
		require.Equalf(t, want, receipts[i].GasUsed, "gas used by tx %d", i)
		require.Equalf(t, cumulative, receipts[i].CumulativeGasUsed, "cumulative gas used after tx %d", i)
	}
}

func TestPerWorkerGasAdmissionDeferGasLowersWorkerLimit(t *testing.T) {
	const limit = uint64(1_000_000)
	runtimeCfg := newTestRuntime(2, newRuntimeRecorder(map[int]bool{}))
	runtimeCfg.BlockGasLimit = limit
	core, err := newPerWorkerTestExecutorCore(runtimeCfg, 2)
	require.NoError(t, err)
	admission := core.gasAdmission

	requireRemaining := func(workerID int, want uint64) {
		t.Helper()
		got, err := admission.RemainingGas(workerID)
		require.NoError(t, err)
		require.Equalf(t, want, got, "remaining gas of worker %d", workerID)
	}

	require.NoError(t, admission.DeferGas(0, 0))
	requireRemaining(0, limit)

	require.NoError(t, admission.DeferGas(0, 300))
	requireRemaining(0, limit-300)
	requireRemaining(1, limit) // other workers keep their full limit

	// Deferred gas lowers the limit that the worker's clock is measured against.
	bumpTopLevelGasConsumed(core.evmByWorker[0], 1_000)
	requireRemaining(0, limit-300-1_000)
	require.NoError(t, admission.RefundGas(0, 200))
	requireRemaining(0, limit-300-800)

	// It accumulates, and is never given back.
	require.NoError(t, admission.DeferGas(0, 700))
	requireRemaining(0, limit-1_000-800)

	// The clock and the deferred gas may use up the limit exactly, but no more.
	require.NoError(t, admission.DeferGas(0, limit-1_000-800))
	requireRemaining(0, 0)
	require.NoError(t, admission.DeferGas(0, 1))
	_, err = admission.RemainingGas(0)
	require.ErrorContains(t, err, "gas limit reached")
	requireRemaining(1, limit)

	// Deferred gas alone may exceed the limit, without the clock having moved.
	require.NoError(t, admission.DeferGas(1, limit+1))
	_, err = admission.RemainingGas(1)
	require.ErrorContains(t, err, "gas limit reached")

	require.ErrorContains(t, admission.DeferGas(2, 1), "out of range")
	require.ErrorContains(t, admission.DeferGas(-1, 1), "out of range")
}

func TestSharedGasAdmissionDeferGasIsNoOp(t *testing.T) {
	const limit = uint64(1_000_000)
	admission := newSharedGasAdmission(limit)

	require.NoError(t, admission.DeferGas(0, 300))
	remaining, err := admission.RemainingGas(0)
	require.NoError(t, err)
	require.Equal(t, limit, remaining, "the shared admission is charged consensus gas at commit instead")
}

// executeTx must hand the gas that an execution deferred to the admission, so
// that a worker's remaining gas is the same whether or not SSTORE gas is
// deferred: only the split between its clock and its limit changes.
func TestExecuteTxChargesDeferredSStoreGasToAdmission(t *testing.T) {
	const limit = uint64(1_000_000)

	run := func(t *testing.T, deferral bool) (data *txExecutionData, clock, remaining uint64) {
		t.Helper()
		block := newSStoreTestBlock(t, 1, sstoreTestSetContract)
		core, err := newPerWorkerTestExecutorCore(block.mvccRuntime(t, 1, limit), 1)
		require.NoError(t, err)
		if deferral {
			core.splitGasCost()
		}
		data, err = core.executeTx(WithWorkerID(context.Background(), 0), 0, 0, startVersionForWorkerGas(0))
		require.NoError(t, err)
		require.NoError(t, data.exec.Err)
		clock, err = core.workerGasConsumed(0)
		require.NoError(t, err)
		remaining, err = core.remainingGas(0)
		require.NoError(t, err)
		return data, clock, remaining
	}

	t.Run("without deferral", func(t *testing.T) {
		data, clock, remaining := run(t, false)
		require.Equal(t, sstoreTestSetGasUsed, data.exec.GasUsed)
		require.Zero(t, data.deferredGas)
		require.Equal(t, sstoreTestSetGasUsed, clock, "the clock counts the SSTORE in full")
		require.Equal(t, limit-sstoreTestSetGasUsed, remaining)
	})

	t.Run("with deferral", func(t *testing.T) {
		data, clock, remaining := run(t, true)
		require.Equal(t, sstoreTestSetGasUsed, data.exec.GasUsed, "deferral must not change what the transaction costs")
		require.Equal(t, sstoreTestSetDeferredGas, data.deferredGas)
		require.Equal(t, sstoreTestSetClockGas, clock, "the SSTORE, to a cold slot, advances the clock by three cold SLOADs only, and the intrinsic gas by its clock gas")
		require.Equal(t, limit-sstoreTestSetGasUsed, remaining, "the deferred gas must still count against the worker's limit")
	})
}

// A transaction that writes no storage defers gas through its LOGs alone, and
// executeTx charges it to the admission just as it does SSTORE gas.
func TestExecuteTxChargesDeferredLogGasToAdmission(t *testing.T) {
	const limit = uint64(1_000_000)

	run := func(t *testing.T, split bool) (data *txExecutionData, clock, remaining uint64) {
		t.Helper()
		block := newSStoreTestBlock(t, 1, logTestContract)
		core, err := newPerWorkerTestExecutorCore(block.mvccRuntime(t, 1, limit), 1)
		require.NoError(t, err)
		if split {
			core.splitGasCost()
		}
		data, err = core.executeTx(WithWorkerID(context.Background(), 0), 0, 0, startVersionForWorkerGas(0))
		require.NoError(t, err)
		require.NoError(t, data.exec.Err)
		clock, err = core.workerGasConsumed(0)
		require.NoError(t, err)
		remaining, err = core.remainingGas(0)
		require.NoError(t, err)
		return data, clock, remaining
	}

	t.Run("without split", func(t *testing.T) {
		data, clock, remaining := run(t, false)
		require.Equal(t, logTestGasUsed, data.exec.GasUsed)
		require.Zero(t, data.deferredGas)
		require.Equal(t, logTestGasUsed, clock, "the clock counts the LOG in full")
		require.Equal(t, limit-logTestGasUsed, remaining)
	})

	t.Run("with split", func(t *testing.T) {
		data, clock, remaining := run(t, true)
		require.Equal(t, logTestGasUsed, data.exec.GasUsed, "splitting must not change what the transaction costs")
		require.Equal(t, logTestDeferredGas, data.deferredGas)
		require.Equal(t, logTestClockGas, clock, "the LOG advances the clock by its clock gas only")
		require.Equal(t, limit-logTestGasUsed, remaining, "the deferred gas must still count against the worker's limit")
	})
}

// The gas an execution deferred is charged even when the execution ends in an
// error that aborts the run.
func TestExecuteTxChargesDeferredSStoreGasWhenExecutionFails(t *testing.T) {
	const limit = uint64(1_000_000)
	block := newSStoreTestBlock(t, 1, sstoreTestSetContract)
	runtimeCfg := block.mvccRuntime(t, 1, limit)
	executeTx := runtimeCfg.ExecuteTx
	errFailed := errors.New("execution failed")
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		if _, err := executeTx(ctx, workerID, txIndex, parsed, txState, evm, remainingGas); err != nil {
			return nil, err
		}
		return nil, errFailed
	}
	core, err := newPerWorkerTestExecutorCore(runtimeCfg, 1)
	require.NoError(t, err)
	core.splitGasCost()

	_, err = core.executeTx(WithWorkerID(context.Background(), 0), 0, 0, startVersionForWorkerGas(0))
	require.ErrorIs(t, err, errFailed)
	remaining, err := core.remainingGas(0)
	require.NoError(t, err)
	require.Equal(t, limit-sstoreTestSetGasUsed, remaining)
}

// sstoreTestExecutor is an executor under test and the core it runs on.
type sstoreTestExecutor struct {
	executor Executor
	core     *executorCore
}

// The executors that schedule by the worker gas clock, and so defer SSTORE gas.
var sstoreTestDeferringExecutors = map[string]func(t *testing.T, block *sstoreTestBlock, workers int, blockGasLimit uint64) sstoreTestExecutor{
	ExecutorTypeDeterministic: func(t *testing.T, block *sstoreTestBlock, workers int, blockGasLimit uint64) sstoreTestExecutor {
		ex, err := newDeterministicTestExecutor(Config{Workers: workers}, block.mvccRuntime(t, workers, blockGasLimit))
		require.NoError(t, err)
		return sstoreTestExecutor{ex, ex.core}
	},
	ExecutorTypeDeterministicSharedGas: func(t *testing.T, block *sstoreTestBlock, workers int, blockGasLimit uint64) sstoreTestExecutor {
		ex, err := newDeterministicExecutor(Config{Workers: workers}, block.mvccRuntime(t, workers, blockGasLimit), func(int) gasAdmission {
			return newSharedGasAdmission(blockGasLimit)
		})
		require.NoError(t, err)
		return sstoreTestExecutor{ex, ex.core}
	},
	ExecutorTypeDeterministicBlockSTM: func(t *testing.T, block *sstoreTestBlock, workers int, blockGasLimit uint64) sstoreTestExecutor {
		blockState := parallel.NewStateDBDeterministicBlockSTMBlockState(block.statedb, block.txHashes(), workers)
		ex, err := newDeterministicBlockSTMExecutor(Config{Workers: workers}, block.runtime(blockState, blockGasLimit))
		require.NoError(t, err)
		return sstoreTestExecutor{ex, ex.core}
	},
	ExecutorTypeDeterministicPrebuilt: func(t *testing.T, block *sstoreTestBlock, workers int, blockGasLimit uint64) sstoreTestExecutor {
		schedule := sstoreTestSchedule(len(block.txs), sstoreTestSetGasUsed)
		ex, err := newPrebuiltScheduleExecutor(Config{Workers: workers}, block.mvccRuntime(t, workers, blockGasLimit), schedule)
		require.NoError(t, err)
		return sstoreTestExecutor{ex, ex.core}
	},
}

// The executors that do not schedule by the worker gas clock. Their behavior
// must not change.
var sstoreTestOtherExecutors = map[string]func(t *testing.T, block *sstoreTestBlock, workers int, blockGasLimit uint64) sstoreTestExecutor{
	ExecutorTypeSequential: func(t *testing.T, block *sstoreTestBlock, _ int, blockGasLimit uint64) sstoreTestExecutor {
		pricer, err := parallel.NewDefaultStateAccessGasPricer(coreparams.TestChainConfig.Rules(big.NewInt(0), false, 0))
		require.NoError(t, err)
		blockState := parallel.NewStateDBLastWriterBlockState(block.statedb, block.txHashes(), 1, pricer)
		ex, err := newSequentialExecutor(block.runtime(blockState, blockGasLimit))
		require.NoError(t, err)
		return sstoreTestExecutor{ex, ex.core}
	},
	ExecutorTypeSequentialValidate: func(t *testing.T, block *sstoreTestBlock, workers int, blockGasLimit uint64) sstoreTestExecutor {
		pricer, err := parallel.NewDefaultStateAccessGasPricer(coreparams.TestChainConfig.Rules(big.NewInt(0), false, 0))
		require.NoError(t, err)
		blockState := parallel.NewStateDBLastWriterBlockState(block.statedb, block.txHashes(), workers, pricer)
		ex, err := newSequentialValidateExecutor(Config{Workers: workers}, block.runtime(blockState, blockGasLimit))
		require.NoError(t, err)
		return sstoreTestExecutor{ex, ex.core}
	},
	ExecutorTypeSequentialValidateMVCC: func(t *testing.T, block *sstoreTestBlock, workers int, blockGasLimit uint64) sstoreTestExecutor {
		ex, err := newSequentialValidateExecutor(Config{Workers: workers}, block.mvccRuntime(t, workers, blockGasLimit))
		require.NoError(t, err)
		return sstoreTestExecutor{ex, ex.core}
	},
	ExecutorTypeBlockSTM: func(t *testing.T, block *sstoreTestBlock, workers int, blockGasLimit uint64) sstoreTestExecutor {
		blockState := parallel.NewStateDBBlockSTMBlockState(block.statedb, block.txHashes(), workers)
		ex, err := newBlockSTMExecutor(Config{Workers: workers}, block.runtime(blockState, blockGasLimit))
		require.NoError(t, err)
		return sstoreTestExecutor{ex, ex.core}
	},
	ExecutorTypeInformed: func(t *testing.T, block *sstoreTestBlock, workers int, blockGasLimit uint64) sstoreTestExecutor {
		blockState := parallel.NewStateDBBlockSTMBlockState(block.statedb, block.txHashes(), workers)
		// The transactions write different slots, so none depends on another.
		dag := &DependencyDAG{Preds: make([][]uint32, len(block.txs))}
		ex, err := newInformedExecutor(Config{Workers: workers}, block.runtime(blockState, blockGasLimit), dag)
		require.NoError(t, err)
		return sstoreTestExecutor{ex, ex.core}
	},
}

// sstoreTestSchedule lays every transaction out on worker 0, one after the
// other, as a packing policy does given that each execution task advances the
// worker's clock by execGas: a transaction's validation task starts right
// after its execution task ends, and the next execution task starts right
// after the validation task ends, one gas later.
func sstoreTestSchedule(txCount int, execGas uint64) *Schedule {
	placements := make([]TxPlacement, txCount)
	var gas uint64
	for i := range placements {
		placements[i].Execute = TaskSlot{Gas: gas}
		gas += execGas
		placements[i].Validate = TaskSlot{Gas: gas}
		gas++
	}
	return &Schedule{Txs: placements}
}

// Every executor must report the same, full gas for a transaction that
// executes an SSTORE. What differs is how far the SSTORE advances the worker
// gas clocks: only the executors that schedule by the clock defer its gas.
func TestDeferredSStoreGasByExecutor(t *testing.T) {
	const (
		txCount = 6
		workers = 2
		limit   = uint64(10_000_000)
	)
	wantReceipts := make([]uint64, txCount)
	for i := range wantReceipts {
		wantReceipts[i] = sstoreTestSetGasUsed
	}

	for name, newExecutor := range sstoreTestDeferringExecutors {
		t.Run(name, func(t *testing.T) {
			ex := newExecutor(t, newSStoreTestBlock(t, txCount, sstoreTestSetContract), workers, limit)
			res, err := ex.executor.Run(context.Background())
			require.NoError(t, err)
			requireSStoreTestReceipts(t, res.Receipts, wantReceipts...)

			clock, deferred := sstoreTestWorkerGas(ex.core)
			require.Equal(t, uint64(txCount)*sstoreTestSetDeferredGas, deferred, "each SSTORE must defer all of its price but three cold SLOADs, and each transaction most of its intrinsic gas")
			// The prebuilt executor's clock is moved to wherever the schedule
			// says, so how far it ends up says nothing about the SSTOREs.
			if name != ExecutorTypeDeterministicPrebuilt {
				require.Less(t, clock, uint64(txCount)*sstoreTestSetGasUsed, "the clocks must not count the SSTOREs in full")
			}

			// Whatever a worker's EVM deferred must have reached its admission.
			if admission, ok := ex.core.gasAdmission.(*perWorkerGasAdmission); ok {
				for workerID, evm := range ex.core.evmByWorker {
					require.Equalf(t, evm.DeferredTopLevelGas(), admission.deferred[workerID].Load(), "deferred gas charged to worker %d", workerID)
				}
			}
		})
	}

	for name, newExecutor := range sstoreTestOtherExecutors {
		t.Run(name, func(t *testing.T) {
			ex := newExecutor(t, newSStoreTestBlock(t, txCount, sstoreTestSetContract), workers, limit)
			res, err := ex.executor.Run(context.Background())
			require.NoError(t, err)
			requireSStoreTestReceipts(t, res.Receipts, wantReceipts...)

			clock, deferred := sstoreTestWorkerGas(ex.core)
			require.Zero(t, deferred, "this executor must not defer SSTORE gas")
			require.GreaterOrEqual(t, clock, uint64(txCount)*sstoreTestSetGasUsed, "the clocks must still count the SSTOREs in full")
		})
	}
}

// The gas an execution deferred stays charged to the worker that ran it even
// when validation rejects the execution and the transaction is re-executed.
func TestDeferredSStoreGasStaysChargedAfterReexecution(t *testing.T) {
	const (
		workers = 2
		limit   = uint64(10_000_000)
	)
	// Both transactions increment the same counter. The second one starts
	// before the first has committed, reads the counter as 0 and fails
	// validation, so it runs again and reads 1.
	wantReceipts := []uint64{sstoreTestCounterFirstGasUsed, sstoreTestCounterLaterGasUsed}

	for _, name := range []string{ExecutorTypeDeterministic, ExecutorTypeDeterministicBlockSTM} {
		t.Run(name, func(t *testing.T) {
			ex := sstoreTestDeferringExecutors[name](t, newSStoreTestBlock(t, 2, sstoreTestCounterContract), workers, limit)
			// The deterministic Block-STM executor may move a worker's clock
			// forward over gas that nothing consumed, which it refunds.
			var fastForwardGas atomic.Uint64
			if blockSTM, ok := ex.executor.(*DeterministicBlockSTMExecutor); ok {
				blockSTM.onFastForward = func(_ int, from, to uint64) { fastForwardGas.Add(to - from) }
			}
			res, err := ex.executor.Run(context.Background())
			require.NoError(t, err)
			requireSStoreTestReceipts(t, res.Receipts, wantReceipts...)
			require.Zero(t, res.ReexecCounts[0])
			require.Equal(t, int64(1), res.ReexecCounts[1], "the second transaction must have been re-executed once")

			// Three executions deferred gas: both first attempts saw an empty
			// counter, and only the re-execution saw a non-zero one.
			wantDeferred := 2*sstoreTestCounterFirstDeferredGas + sstoreTestCounterLaterDeferredGas
			_, deferred := sstoreTestWorkerGas(ex.core)
			require.Equal(t, wantDeferred, deferred)

			admission := ex.core.gasAdmission.(*perWorkerGasAdmission)
			var charged uint64
			for workerID := range ex.core.evmByWorker {
				charged += admission.deferred[workerID].Load()
			}
			require.Equal(t, wantDeferred, charged, "the rejected execution's deferred gas must stay charged")

			// Nor may it be given back any other way: between them the workers
			// must have used up all of it from their budgets, on top of what
			// their clocks counted for work.
			clock, _ := sstoreTestWorkerGas(ex.core)
			var used uint64
			for workerID := range ex.core.evmByWorker {
				remaining, err := ex.core.remainingGas(workerID)
				require.NoError(t, err)
				used += limit - remaining
			}
			require.Equal(t, clock-fastForwardGas.Load()+wantDeferred, used, "the rejected execution's deferred gas must still count against a worker's budget")
		})
	}
}

// Deferred gas must count against a worker's budget: a worker runs out of gas
// when its clock and its deferred gas together reach the limit, not when its
// clock alone does.
func TestDeferredSStoreGasCountsTowardsWorkerBudget(t *testing.T) {
	const (
		txCount = 3
		// One worker, so every transaction draws on the same budget. Each one
		// costs the worker sstoreTestSetGasUsed, about 43k, and the worker
		// needs sstoreTestAdmissionGas left to start one, so three need about
		// 191k.
		enough = uint64(250_000)
		// The worker's clock advances by only about 12k per transaction, though.
		// Were that all that counted, this would be plenty.
		tooLittle = uint64(180_000)
	)
	// What the clock alone could need: three executions, at most two extra gas
	// of bookkeeping for each, and headroom for a transaction's gas limit plus
	// the execution pre-charge.
	clockOnlyNeed := txCount*(sstoreTestSetClockGas+2) + sstoreTestAdmissionGas
	require.Greater(t, tooLittle, clockOnlyNeed, "the limit must only be too little because of deferred gas")

	for _, name := range []string{ExecutorTypeDeterministic, ExecutorTypeDeterministicBlockSTM} {
		t.Run(name, func(t *testing.T) {
			run := func(limit uint64) error {
				ex := sstoreTestDeferringExecutors[name](t, newSStoreTestBlock(t, txCount, sstoreTestSetContract), 1, limit)
				_, err := ex.executor.Run(context.Background())
				return err
			}
			require.NoError(t, run(enough))
			require.ErrorContains(t, run(tooLittle), "gas limit reached")
		})
	}
}

// A worker admits a transaction once, when it starts executing it. After the
// execution less than the transaction's gas limit may remain, and that must
// not stop the transaction from committing.
func TestPerWorkerAdmissionDoesNotRecheckGasLimitAtCommit(t *testing.T) {
	const txCount = 3
	// One worker runs three transactions. To start the third it needs
	// sstoreTestAdmissionGas on top of what the first two cost it, each of
	// which also advanced its clock by one when it committed. What is left
	// once the third has executed is far less than its gas limit.
	const limit = 2*(sstoreTestSetGasUsed+1) + sstoreTestAdmissionGas
	require.Less(t, limit-txCount*sstoreTestSetGasUsed, sstoreTestTxGasLimit)

	for _, name := range []string{ExecutorTypeDeterministic, ExecutorTypeDeterministicPrebuilt} {
		t.Run(name, func(t *testing.T) {
			run := func(limit uint64) error {
				ex := sstoreTestDeferringExecutors[name](t, newSStoreTestBlock(t, txCount, sstoreTestSetContract), 1, limit)
				_, err := ex.executor.Run(context.Background())
				return err
			}
			require.NoError(t, run(limit))
			require.ErrorContains(t, run(limit-1), "gas limit reached", "the worker must still be refused a transaction it cannot start")
		})
	}
}

// A prebuilt schedule that reserves room on a worker for the gas its tasks
// defer must not have that gas counted against the worker twice.
func TestPrebuiltScheduleIdleSpansAbsorbDeferredSStoreGas(t *testing.T) {
	const txCount = 4

	run := func(t *testing.T, schedule *Schedule, limit uint64) (*PrebuiltScheduleExecutor, error) {
		t.Helper()
		txCount := len(schedule.Txs)
		block := newSStoreTestBlock(t, txCount, sstoreTestSetContract)
		ex, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, block.mvccRuntime(t, 1, limit), schedule)
		require.NoError(t, err)
		res, err := ex.Run(context.Background())
		if err == nil {
			wantReceipts := make([]uint64, txCount)
			for i := range wantReceipts {
				wantReceipts[i] = sstoreTestSetGasUsed
			}
			requireSStoreTestReceipts(t, res.Receipts, wantReceipts...)
		}
		return ex, err
	}
	requireRemaining := func(t *testing.T, ex *PrebuiltScheduleExecutor, want uint64) {
		t.Helper()
		got, err := ex.core.remainingGas(0)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}

	// Each subtest gives the worker exactly what it needs to be admitted to its
	// last execution, which is where its budget is tightest: what it has used
	// by then, plus sstoreTestAdmissionGas. One gas less must not be enough.

	t.Run("schedule laid out with full SSTORE gas", func(t *testing.T) {
		// Each execution task is given room for all of the gas it consumes, so
		// it leaves the worker short of its next task by what it deferred.
		schedule := sstoreTestSchedule(txCount, sstoreTestSetGasUsed)
		last := schedule.Txs[txCount-1]
		// By its last execution the worker has used what its clock says, and
		// no more, exactly as before SSTORE gas was deferred.
		limit := last.Execute.Gas + sstoreTestAdmissionGas

		ex, err := run(t, schedule, limit)
		require.NoError(t, err, "the schedule fits the limit it was laid out for")
		require.Zero(t, ex.unabsorbedDeferredGas[0], "every execution was followed by an idle span long enough to absorb what it deferred")
		requireRemaining(t, ex, limit-(last.Validate.Gas+1))

		_, err = run(t, schedule, limit-1)
		require.ErrorContains(t, err, "gas limit reached")
	})

	t.Run("schedule with idle spans longer than the deferred gas", func(t *testing.T) {
		// Each execution task is given room for its transaction's whole gas
		// limit. Only the part of that room that stands in for deferred gas is
		// absorbed; the rest is idle time, which counts against the budget.
		schedule := sstoreTestSchedule(txCount, sstoreTestTxGasLimit)
		last := schedule.Txs[txCount-1]
		limit := last.Execute.Gas + sstoreTestAdmissionGas

		ex, err := run(t, schedule, limit)
		require.NoError(t, err)
		require.Zero(t, ex.unabsorbedDeferredGas[0])
		requireRemaining(t, ex, limit-(last.Validate.Gas+1))

		_, err = run(t, schedule, limit-1)
		require.ErrorContains(t, err, "gas limit reached")
	})

	t.Run("schedule with idle spans shorter than the deferred gas", func(t *testing.T) {
		// Each execution task is followed by a span that can absorb only part of
		// what the execution deferred. The rest stays charged.
		const (
			span      = uint64(1_000)
			leftOver  = sstoreTestSetDeferredGas - span // by each execution
			atTheEnd  = txCount * leftOver
			beforeEnd = (txCount - 1) * leftOver // when the last execution starts
		)
		schedule := sstoreTestSchedule(txCount, sstoreTestSetClockGas+span)
		last := schedule.Txs[txCount-1]
		limit := last.Execute.Gas + beforeEnd + sstoreTestAdmissionGas

		ex, err := run(t, schedule, limit)
		require.NoError(t, err)
		require.Equal(t, uint64(atTheEnd), ex.unabsorbedDeferredGas[0])
		requireRemaining(t, ex, limit-atTheEnd-(last.Validate.Gas+1))

		_, err = run(t, schedule, limit-1)
		require.ErrorContains(t, err, "gas limit reached")
	})

	t.Run("deferred gas carried over to a later idle span", func(t *testing.T) {
		// The span after the first execution is too short for what it deferred.
		// What is left over is still charged when the second execution starts,
		// and is absorbed, together with what the second execution defers, by
		// the long span after that one.
		const (
			shortSpan = uint64(1_000)
			longSpan  = uint64(80_000)
			leftOver  = sstoreTestSetDeferredGas - shortSpan
			validate0 = sstoreTestSetClockGas + shortSpan
			execute1  = validate0 + 1
			validate1 = execute1 + sstoreTestSetClockGas + longSpan
			limit     = execute1 + leftOver + sstoreTestAdmissionGas
		)
		require.Greater(t, longSpan, leftOver+sstoreTestSetDeferredGas, "the long span must be able to absorb everything left")
		schedule := &Schedule{Txs: []TxPlacement{
			{Execute: TaskSlot{Gas: 0}, Validate: TaskSlot{Gas: validate0}},
			{Execute: TaskSlot{Gas: execute1}, Validate: TaskSlot{Gas: validate1}},
		}}

		ex, err := run(t, schedule, limit)
		require.NoError(t, err)
		require.Zero(t, ex.unabsorbedDeferredGas[0])
		requireRemaining(t, ex, limit-(validate1+1))

		_, err = run(t, schedule, limit-1)
		require.ErrorContains(t, err, "gas limit reached")
	})

	t.Run("schedule laid out with the deferring clock", func(t *testing.T) {
		// Each execution task is given room only for how far it advances the
		// clock, so the worker is never idle and nothing absorbs what it defers.
		// The deferred gas counts against the worker's limit in full.
		const (
			atTheEnd  = txCount * sstoreTestSetDeferredGas
			beforeEnd = (txCount - 1) * sstoreTestSetDeferredGas // when the last execution starts
		)
		schedule := sstoreTestSchedule(txCount, sstoreTestSetClockGas)
		last := schedule.Txs[txCount-1]
		limit := last.Execute.Gas + beforeEnd + sstoreTestAdmissionGas

		ex, err := run(t, schedule, limit)
		require.NoError(t, err)
		require.Equal(t, uint64(atTheEnd), ex.unabsorbedDeferredGas[0])
		requireRemaining(t, ex, limit-atTheEnd-(last.Validate.Gas+1))

		_, err = run(t, schedule, limit-1)
		require.ErrorContains(t, err, "gas limit reached")
	})
}

// A re-execution inside a validation task defers gas on the validating worker,
// which the next idle span of that worker's schedule has to absorb as well.
func TestPrebuiltScheduleIdleSpansAbsorbGasDeferredByReexecution(t *testing.T) {
	// Three increments of the same counter on two workers, laid out with full
	// SSTORE gas. Transactions 0 and 1 execute side by side from gas 0, so
	// both read the counter as 0. Transaction 1 therefore fails validation on
	// worker 1 and is re-executed there, and transaction 2 is scheduled after
	// that. Each validation advances its worker's clock by one.
	const (
		first = sstoreTestCounterFirstGasUsed
		later = sstoreTestCounterLaterGasUsed

		validate0 = first             // worker 0, when its execution of tx 0 ends
		validate1 = first + 1         // worker 1, once tx 0 has committed
		commit1   = validate1 + later // tx 1 re-executed, about to commit
		execute2  = commit1 + 2       // worker 0, once tx 1 has committed
		validate2 = execute2 + later + 5
		// Comfortably more than either worker uses.
		limit = validate2 + 1 + sstoreTestTxGasLimit
	)
	schedule := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: validate0, WorkerID: 0}},
		{Execute: TaskSlot{Gas: 0, WorkerID: 1}, Validate: TaskSlot{Gas: validate1, WorkerID: 1}},
		{Execute: TaskSlot{Gas: execute2, WorkerID: 0}, Validate: TaskSlot{Gas: validate2, WorkerID: 1}},
	}}

	block := newSStoreTestBlock(t, 3, sstoreTestCounterContract)
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 2}, block.mvccRuntime(t, 2, limit), schedule)
	require.NoError(t, err)
	res, err := ex.Run(context.Background())
	require.NoError(t, err)
	requireSStoreTestReceipts(t, res.Receipts, first, later, later)
	require.Equal(t, []int64{0, 1, 0}, res.ReexecCounts)

	// Each worker must be left with what it would have without deferral, when
	// its clock alone counted and ran to the end of its last task.
	remaining0, err := ex.core.remainingGas(0)
	require.NoError(t, err)
	require.Equal(t, limit-(execute2+later), remaining0)
	remaining1, err := ex.core.remainingGas(1)
	require.NoError(t, err)
	require.Equal(t, limit-(validate2+1), remaining1)

	// Worker 0 ends on an execution, which nothing follows to absorb. Worker 1
	// skipped an idle span after the re-execution, which absorbed what it deferred.
	require.Equal(t, sstoreTestCounterLaterDeferredGas, ex.unabsorbedDeferredGas[0])
	require.Zero(t, ex.unabsorbedDeferredGas[1])
}

// refundObservingAdmission lets a test look at the admission at the moment a
// refund has been made.
type refundObservingAdmission struct {
	gasAdmission
	afterRefund func()
}

func (a *refundObservingAdmission) RefundGas(workerID int, gas uint64) error {
	err := a.gasAdmission.RefundGas(workerID, gas)
	a.afterRefund()
	return err
}

// When Rule 1 skips an idle span that stands in for deferred gas, the worker's
// remaining gas may be read between the refund and the clock advance. What is
// read there must never be less than the settled value, so the refund has to
// come first, and has to be usable while it still exceeds what the clock has
// counted.
func TestPrebuiltScheduleAbsorbsDeferredGasBeforeAdvancingClock(t *testing.T) {
	const limit = uint64(1_000_000)
	// A transaction that defers more gas than its clock advances by, so that
	// the refund runs ahead of the clock.
	block := newSStoreTestBlock(t, 1, sstoreTestDoubleSetContract)
	schedule := sstoreTestSchedule(1, sstoreTestDoubleSetGasUsed)
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, block.mvccRuntime(t, 1, limit), schedule)
	require.NoError(t, err)

	// Run the execution task, which leaves the worker's clock short of the
	// validation task's start by what the execution deferred.
	require.NoError(t, ex.runExecutionTask(WithWorkerID(context.Background(), 0), 0, 0, make([]slotDurations, 1), time.Now()))
	require.Equal(t, sstoreTestDoubleSetDeferredGas, ex.unabsorbedDeferredGas[0])
	validate := scheduledTask{Kind: TaskKindValidate, TxIndex: 0, Gas: schedule.Txs[0].Validate.Gas}
	settled := limit - validate.Gas

	admission := ex.core.gasAdmission
	refunds := 0
	ex.core.gasAdmission = &refundObservingAdmission{gasAdmission: admission, afterRefund: func() {
		refunds++
		clock, err := ex.core.workerGasConsumed(0)
		require.NoError(t, err)
		require.Equal(t, sstoreTestDoubleSetClockGas, clock, "the refund must be made before the clock advances")
		// The refund exceeds what the clock has counted so far.
		require.Greater(t, sstoreTestDoubleSetDeferredGas, clock)
		remaining, err := admission.RemainingGas(0)
		require.NoError(t, err)
		require.GreaterOrEqual(t, remaining, settled, "a reader must never see less than the settled value")
		require.LessOrEqual(t, remaining, settled+sstoreTestDoubleSetDeferredGas, "nor more than the absorbed gas above it")
	}}

	liveGas, err := ex.advanceToScheduledStart(0, validate)
	require.NoError(t, err)
	require.Equal(t, validate.Gas, liveGas)
	require.Equal(t, 1, refunds)
	require.Zero(t, ex.unabsorbedDeferredGas[0])
	remaining, err := ex.core.remainingGas(0)
	require.NoError(t, err)
	require.Equal(t, settled, remaining)
}
