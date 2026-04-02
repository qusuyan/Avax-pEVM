package core

import (
	"context"
	"fmt"
	"math/big"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/crypto"
	ethparams "github.com/ava-labs/libevm/params"
)

type txExecutionData struct {
	txState parallel.TxnState
	err     error
	gasUsed uint64
	failed  bool
}

var txExecutionDataPool = sync.Pool{
	New: func() any {
		return new(txExecutionData)
	},
}

func acquireTxExecutionData(txState parallel.TxnState, gasUsed uint64, failed bool, err error) *txExecutionData {
	data := txExecutionDataPool.Get().(*txExecutionData)
	data.txState = txState
	data.gasUsed = gasUsed
	data.failed = failed
	data.err = err
	return data
}

func releaseTxExecutionData(data *txExecutionData) {
	if data == nil {
		return
	}
	*data = txExecutionData{}
	txExecutionDataPool.Put(data)
}

type txExecutionSlot struct {
	state atomic.Uint32
	data  atomic.Pointer[txExecutionData]
}

const (
	txSlotIdle uint32 = iota
	txSlotRunning
	txSlotReady
)

type stateProcessorBlockExecutorDriver struct {
	config *params.ChainConfig
	vmCfg  vm.Config

	txs         types.Transactions
	messages    []*Message
	blockNumber *big.Int
	blockHash   common.Hash
	blockCtx    vm.BlockContext
	blockState  parallel.BlockState

	slots []txExecutionSlot

	initialGasLimit uint64
	remainingGas    atomic.Uint64

	evmByWorker []*vm.EVM

	txStatePool    sync.Pool
	txStateFactory parallel.TxnStateFactory
}

type stateProcessorExecutorDriverFactory struct {
	config          *params.ChainConfig
	chain           ChainContext
	block           *types.Block
	statedb         *state.StateDB
	vmCfg           vm.Config
	txStateFactory  parallel.TxnStateFactory
	parallelWorkers int
}

func newStateProcessorBlockExecutorDriver(
	config *params.ChainConfig,
	chain ChainContext,
	block *types.Block,
	blockState parallel.BlockState,
	vmCfg vm.Config,
	txStateFactory parallel.TxnStateFactory,
) (*stateProcessorBlockExecutorDriver, error) {
	header := block.Header()
	signer := types.MakeSigner(config, header.Number, header.Time)

	txs := block.Transactions()
	messages := make([]*Message, len(txs))
	for i, tx := range txs {
		msg, err := TransactionToMessage(tx, signer, header.BaseFee)
		if err != nil {
			return nil, fmt.Errorf("could not apply tx %d [%v]: %w", i, tx.Hash().Hex(), err)
		}
		messages[i] = msg
	}

	d := &stateProcessorBlockExecutorDriver{
		config:          config,
		vmCfg:           vmCfg,
		txs:             txs,
		messages:        messages,
		blockNumber:     new(big.Int).Set(header.Number),
		blockHash:       block.Hash(),
		blockCtx:        NewEVMBlockContext(header, chain, nil),
		blockState:      blockState,
		slots:           make([]txExecutionSlot, len(txs)),
		evmByWorker:     make([]*vm.EVM, normalizeWorkerCount(vmCfg.ParallelExecutionWorkers)),
		initialGasLimit: header.GasLimit,
		txStateFactory:  txStateFactory,
	}
	if d.txStateFactory == nil {
		d.txStateFactory = parallel.NewParallelDeltaTxnState
	}
	d.txStatePool.New = func() any {
		return d.txStateFactory(blockState, common.Hash{}, 0, 0, 0)
	}
	d.initWorkerEVMs()
	d.remainingGas.Store(header.GasLimit)
	return d, nil
}

func (b stateProcessorExecutorDriverFactory) newDriver(blockState parallel.BlockState) (blockexecutor.Driver, error) {
	return newStateProcessorBlockExecutorDriver(
		b.config,
		b.chain,
		b.block,
		blockState,
		b.vmCfg,
		b.txStateFactory,
	)
}

func (b stateProcessorExecutorDriverFactory) txHashes() []common.Hash {
	txs := b.block.Transactions()
	txHashes := make([]common.Hash, len(txs))
	for i, tx := range txs {
		txHashes[i] = tx.Hash()
	}
	return txHashes
}

func (b stateProcessorExecutorDriverFactory) normalizeWorkerCount() int {
	return normalizeWorkerCount(b.parallelWorkers)
}

func (b stateProcessorExecutorDriverFactory) NewLastWriterWinsDriver() (blockexecutor.Driver, error) {
	blockState := parallel.NewStateDBLastWriterBlockState(b.statedb, b.txHashes(), b.normalizeWorkerCount())
	return b.newDriver(blockState)
}

func (b stateProcessorExecutorDriverFactory) NewMVCCDriver() (blockexecutor.Driver, error) {
	blockState := parallel.NewStateDBMVCCBlockState(b.statedb, b.txHashes(), b.normalizeWorkerCount())
	return b.newDriver(blockState)
}

func (d *stateProcessorBlockExecutorDriver) TxCount() int {
	return len(d.txs)
}

func (d *stateProcessorBlockExecutorDriver) WriteBack() error {
	deleteEmptyObjects := d.config.IsByzantium(d.blockNumber) || d.config.IsEIP158(d.blockNumber)
	return d.blockState.WriteBack(deleteEmptyObjects)
}

func (d *stateProcessorBlockExecutorDriver) Execute(ctx context.Context, txIndex int, nonce uint32) error {
	if txIndex < 0 || txIndex >= len(d.txs) {
		return fmt.Errorf("tx index %d out of range", txIndex)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	slot := &d.slots[txIndex]
	tx := d.txs[txIndex]
	msg := d.messages[txIndex]
	for {
		state := slot.state.Load()
		if state == txSlotRunning {
			return fmt.Errorf("tx %d already has a running task", txIndex)
		}
		if state == txSlotIdle || state == txSlotReady {
			if slot.state.CompareAndSwap(state, txSlotRunning) {
				break
			}
			continue
		}
		return fmt.Errorf("tx %d has invalid slot state %d", txIndex, state)
	}

	workerID, err := d.workerIDFromContext(ctx)
	if err != nil {
		slot.state.Store(txSlotIdle)
		return err
	}

	if stale := slot.data.Swap(nil); stale != nil {
		d.releaseExecutionData(stale)
	}

	txState := d.acquireTxnState()
	txState.Reset(d.blockState, tx.Hash(), txIndex, workerID, nonce)

	remainingGasSnapshot := d.remainingGas.Load()
	gp := new(GasPool).AddGas(remainingGasSnapshot)
	evm, err := d.acquireWorkerEVM(workerID)
	if err != nil {
		d.releaseTxnState(txState)
		slot.state.Store(txSlotIdle)
		return err
	}
	evm.Reset(NewEVMTxContext(msg), txState)

	result, err := ApplyMessage(evm, msg, gp)
	if err != nil {
		// ApplyMessage has an error - it may be resolved during validation
		data := acquireTxExecutionData(txState, 0, false, err)
		slot.data.Store(data)
		slot.state.Store(txSlotReady)
		return nil
	}

	execResult := acquireTxExecutionData(txState, result.UsedGas, result.Failed(), nil)
	slot.data.Store(execResult)
	slot.state.Store(txSlotReady)

	return nil
}

func (d *stateProcessorBlockExecutorDriver) Validate(ctx context.Context, txIndex int) (bool, error) {
	if txIndex < 0 || txIndex >= len(d.txs) {
		return false, fmt.Errorf("tx index %d out of range", txIndex)
	}
	workerID, err := d.workerIDFromContext(ctx)
	if err != nil {
		return false, err
	}
	slot := &d.slots[txIndex]
	if slot.state.Load() != txSlotReady {
		return false, fmt.Errorf("tx %d is not ready for validation", txIndex)
	}
	result := slot.data.Load()
	if result == nil {
		return false, fmt.Errorf("tx %d has no execution result to validate", txIndex)
	}
	// validate if read set has changed
	if !d.blockState.ValidateReadSet(result.txState.ReadSet(), parallel.ERROR_VERSION, workerID) {
		return false, nil
	}
	return true, nil
}

func (d *stateProcessorBlockExecutorDriver) Commit(txIndex int) (*blockexecutor.TxResult, error) {
	if txIndex < 0 || txIndex >= len(d.txs) {
		return nil, fmt.Errorf("tx index %d out of range", txIndex)
	}
	slot := &d.slots[txIndex]
	if !slot.state.CompareAndSwap(txSlotReady, txSlotRunning) {
		return nil, fmt.Errorf("tx %d is not ready for commit", txIndex)
	}
	result := slot.data.Load()
	if result == nil {
		slot.state.Store(txSlotReady)
		return nil, fmt.Errorf("tx %d has no execution result to commit", txIndex)
	}

	if result.err != nil {
		// Txn failed, no gas consumed, continue
		slot.data.Store(nil)
		slot.state.Store(txSlotReady)
		txErr := result.err
		d.releaseExecutionData(result)
		return &blockexecutor.TxResult{Err: txErr}, nil
	}

	// Canonical block admission reserves the full tx gas limit up front via GasPool.SubGas(msg.GasLimit).
	// Keep that final decision at commit time so validation only answers read-set consistency.
	if d.messages[txIndex].GasLimit > d.remainingGas.Load() {
		slot.state.Store(txSlotReady)
		return nil, ErrGasLimitReached
	}

	remainingAfter, err := d.consumeGas(result.gasUsed)
	if err != nil {
		slot.state.Store(txSlotReady)
		return nil, err
	}
	if err := result.txState.CommitTxn(); err != nil {
		slot.data.Store(nil)
		d.releaseExecutionData(result)
		slot.state.Store(txSlotReady)
		return nil, err
	}

	receipt := d.buildReceipt(txIndex, result)
	receipt.CumulativeGasUsed = d.initialGasLimit - remainingAfter
	slot.data.Store(nil)
	slot.state.Store(txSlotIdle)
	d.releaseExecutionData(result)

	return &blockexecutor.TxResult{Receipt: receipt}, nil
}

func (d *stateProcessorBlockExecutorDriver) consumeGas(gasUsed uint64) (uint64, error) {
	for {
		remaining := d.remainingGas.Load()
		if gasUsed > remaining {
			return 0, ErrGasLimitReached
		}
		remainingAfter := remaining - gasUsed
		if d.remainingGas.CompareAndSwap(remaining, remainingAfter) {
			return remainingAfter, nil
		}
	}
}

func (d *stateProcessorBlockExecutorDriver) workerIDFromContext(ctx context.Context) (int, error) {
	workerID, ok := blockexecutor.WorkerIDFromContext(ctx)
	if !ok {
		return 0, fmt.Errorf("missing worker ID in execution context")
	}
	if workerID < 0 {
		return 0, fmt.Errorf("invalid worker ID %d", workerID)
	}
	return workerID, nil
}

func (d *stateProcessorBlockExecutorDriver) acquireWorkerEVM(workerID int) (*vm.EVM, error) {
	if len(d.evmByWorker) == 0 {
		return nil, fmt.Errorf("no worker EVMs configured")
	}
	if workerID < 0 || workerID >= len(d.evmByWorker) {
		return nil, fmt.Errorf("worker ID %d out of range [0,%d)", workerID, len(d.evmByWorker))
	}
	evm := d.evmByWorker[workerID]
	if evm == nil {
		return nil, fmt.Errorf("worker EVM for worker ID %d is not initialized", workerID)
	}
	return evm, nil
}

func normalizeWorkerCount(configured int) int {
	if configured > 0 {
		return configured
	}
	n := runtime.GOMAXPROCS(0)
	if n <= 0 {
		return 1
	}
	return n
}

func (d *stateProcessorBlockExecutorDriver) initWorkerEVMs() {
	// Use one lightweight placeholder tx-state to initialize worker-scoped EVMs.
	placeholder := d.txStateFactory(d.blockState, common.Hash{}, 0, 0, 1)
	for i := range d.evmByWorker {
		d.evmByWorker[i] = vm.NewEVM(d.blockCtx, vm.TxContext{}, placeholder, d.config, d.vmCfg)
	}
}

func (d *stateProcessorBlockExecutorDriver) acquireTxnState() parallel.TxnState {
	return d.txStatePool.Get().(parallel.TxnState)
}

func (d *stateProcessorBlockExecutorDriver) releaseTxnState(txState parallel.TxnState) {
	if txState == nil {
		return
	}
	txState.Reset(nil, common.Hash{}, 0, 0, 0)
	d.txStatePool.Put(txState)
}

func (d *stateProcessorBlockExecutorDriver) releaseExecutionData(data *txExecutionData) {
	if data == nil {
		return
	}
	d.releaseTxnState(data.txState)
	releaseTxExecutionData(data)
}

func (d *stateProcessorBlockExecutorDriver) buildReceipt(txIndex int, result *txExecutionData) *types.Receipt {
	tx := d.txs[txIndex]
	msg := d.messages[txIndex]
	receipt := &types.Receipt{
		Type: tx.Type(),
		// CumulativeGasUsed is assigned deterministically at commit time.
		GasUsed:          result.gasUsed,
		TxHash:           tx.Hash(),
		BlockHash:        d.blockHash,
		BlockNumber:      d.blockNumber,
		TransactionIndex: uint(txIndex),
	}
	if result.failed {
		receipt.Status = types.ReceiptStatusFailed
	} else {
		receipt.Status = types.ReceiptStatusSuccessful
	}
	if tx.Type() == types.BlobTxType {
		receipt.BlobGasUsed = uint64(len(tx.BlobHashes()) * ethparams.BlobTxBlobGasPerBlob)
		receipt.BlobGasPrice = d.blockCtx.BlobBaseFee
	}
	if msg.To == nil {
		receipt.ContractAddress = crypto.CreateAddress(msg.From, tx.Nonce())
	}
	receipt.Logs = result.txState.GetLogs(tx.Hash(), d.blockNumber.Uint64(), d.blockHash)
	receipt.Bloom = types.CreateBloom(types.Receipts{receipt})
	return receipt
}

var _ blockexecutor.Driver = (*stateProcessorBlockExecutorDriver)(nil)
