package blockexecutor

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	ethparams "github.com/ava-labs/libevm/params"
)

type txPlan struct {
	tx        *types.Transaction
	parseOnce sync.Once
	parsed    any
	parseErr  error
}

type txExecutionData struct {
	txState  parallel.TxnState
	exec     *ExecutionResult
	workerID int
}

type gasAdmission interface {
	RemainingGas(workerID int) (uint64, error)
	ConsumeGas(workerID int, gasUsed uint64) (uint64, error)
}

type sharedGasAdmission struct {
	remaining atomic.Uint64
}

func newSharedGasAdmission(initialGas uint64) *sharedGasAdmission {
	admission := &sharedGasAdmission{}
	admission.remaining.Store(initialGas)
	return admission
}

func (g *sharedGasAdmission) RemainingGas(_ int) (uint64, error) {
	return g.remaining.Load(), nil
}

func (g *sharedGasAdmission) ConsumeGas(_ int, gasUsed uint64) (uint64, error) {
	for {
		remaining := g.remaining.Load()
		if gasUsed > remaining {
			return 0, fmt.Errorf("gas limit reached")
		}
		remainingAfter := remaining - gasUsed
		if g.remaining.CompareAndSwap(remaining, remainingAfter) {
			return remainingAfter, nil
		}
	}
}

// perWorkerGasAdmission derives each worker's remaining gas budget directly
// from its EVM's top-level gas counter, so there is a single source of truth
// for per-worker gas consumption. The structure keeps no counter of its own:
// RemainingGas is computed as initialGas - evm.TopLevelGasConsumed(workerID)
// at every probe.
type perWorkerGasAdmission struct {
	core        *executorCore
	initialGas  uint64
	workerCount int
}

func newPerWorkerGasAdmission(workerCount int, initialGas uint64) *perWorkerGasAdmission {
	if workerCount <= 0 {
		workerCount = 1
	}
	return &perWorkerGasAdmission{
		initialGas:  initialGas,
		workerCount: workerCount,
	}
}

// bindCore wires the admission controller to the executorCore that owns the
// per-worker EVMs. The core/admission relationship is bidirectional (core
// holds the admission, admission reads core.workerGasConsumed), so we bind
// after the core is constructed instead of threading the dependency through
// the constructor argument list.
func (g *perWorkerGasAdmission) bindCore(core *executorCore) {
	g.core = core
}

func (g *perWorkerGasAdmission) RemainingGas(workerID int) (uint64, error) {
	if err := g.checkWorkerID(workerID); err != nil {
		return 0, err
	}
	if g.core == nil {
		return 0, fmt.Errorf("per-worker gas admission not bound to executor core")
	}
	consumed, err := g.core.workerGasConsumed(workerID)
	if err != nil {
		return 0, err
	}
	if consumed > g.initialGas {
		return 0, fmt.Errorf("gas limit reached")
	}
	return g.initialGas - consumed, nil
}

// ConsumeGas is a no-op for the per-worker admission controller. The worker
// EVM's top-level gas counter is the single source of truth for consumed
// gas and is already advanced during execution, so a separate charge at
// commit time would double-count. The admission's caller (executorCore.commitTx)
// gates new work via the txGasLimit > remainingGas check immediately before
// invoking ConsumeGas, so the bound check is not duplicated here either.
func (g *perWorkerGasAdmission) ConsumeGas(workerID int, _ uint64) (uint64, error) {
	return g.RemainingGas(workerID)
}

func (g *perWorkerGasAdmission) checkWorkerID(workerID int) error {
	if workerID < 0 || workerID >= g.workerCount {
		return fmt.Errorf("worker ID %d out of range [0,%d)", workerID, g.workerCount)
	}
	return nil
}

type executorCore struct {
	runtime         *Runtime
	txs             types.Transactions
	plans           []txPlan
	evmByWorker     []*vm.EVM
	txStatePool     sync.Pool
	initialGasLimit uint64
	gasAdmission    gasAdmission
	cumulativeGas   atomic.Uint64
}

func newExecutorCore(runtimeCfg *Runtime, workerCount int, gasAdmission gasAdmission) (*executorCore, error) {
	if runtimeCfg.BlockState == nil {
		return nil, fmt.Errorf("nil block state")
	}
	if runtimeCfg.TxnStateFactory == nil {
		return nil, fmt.Errorf("nil txn state factory")
	}
	if runtimeCfg.NewWorkerEVM == nil {
		return nil, fmt.Errorf("nil worker EVM factory")
	}
	if runtimeCfg.ParseTx == nil {
		return nil, fmt.Errorf("nil tx parser")
	}
	if runtimeCfg.ExecuteTx == nil {
		return nil, fmt.Errorf("nil tx executor")
	}
	if runtimeCfg.BuildReceipt == nil {
		return nil, fmt.Errorf("nil receipt builder")
	}
	if runtimeCfg.WriteBack == nil {
		return nil, fmt.Errorf("nil writeback callback")
	}
	if gasAdmission == nil {
		return nil, fmt.Errorf("nil gas admission controller")
	}

	normalizedWorkers := workerCount
	if normalizedWorkers <= 0 {
		normalizedWorkers = runtime.GOMAXPROCS(0)
		if normalizedWorkers <= 0 {
			normalizedWorkers = 1
		}
	}

	core := &executorCore{
		runtime:         runtimeCfg,
		txs:             runtimeCfg.Txs,
		plans:           make([]txPlan, len(runtimeCfg.Txs)),
		evmByWorker:     make([]*vm.EVM, normalizedWorkers),
		initialGasLimit: runtimeCfg.BlockGasLimit,
		gasAdmission:    gasAdmission,
	}
	for i := range runtimeCfg.Txs {
		core.plans[i].tx = runtimeCfg.Txs[i]
	}
	core.txStatePool.New = func() any {
		return runtimeCfg.TxnStateFactory(runtimeCfg.BlockState, common.Hash{}, 0, 0, parallel.ERROR_VERSION)
	}
	if err := core.initWorkerEVMs(); err != nil {
		return nil, err
	}
	// perWorkerGasAdmission needs the core after construction so it can derive
	// remaining gas from each worker EVM's top-level gas counter; the
	// admission was constructed before the core exists.
	if pw, ok := gasAdmission.(*perWorkerGasAdmission); ok {
		pw.bindCore(core)
	}
	if bindable, ok := runtimeCfg.BlockState.(parallel.WorkerGasBindable); ok {
		bindable.BindWorkerGasMeter(core)
	}
	return core, nil
}

func (c *executorCore) txCount() int {
	return len(c.txs)
}

func (c *executorCore) parseTx(txIndex int) (any, error) {
	if txIndex < 0 || txIndex >= len(c.plans) {
		return nil, fmt.Errorf("tx index %d out of range", txIndex)
	}
	plan := &c.plans[txIndex]
	plan.parseOnce.Do(func() {
		plan.parsed, plan.parseErr = c.runtime.ParseTx(txIndex, plan.tx)
	})
	return plan.parsed, plan.parseErr
}

func (c *executorCore) executeTx(ctx context.Context, workerID int, txIndex int, snapshotVersion parallel.ObjectVersion) (*txExecutionData, error) {
	if txIndex < 0 || txIndex >= len(c.txs) {
		return nil, fmt.Errorf("tx index %d out of range", txIndex)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	parsed, err := c.parseTx(txIndex)
	if err != nil {
		return nil, err
	}
	evm, err := c.acquireWorkerEVM(workerID)
	if vm.AlignSchedulerGasWithExecutionTime {
		evm.ConsumeTopLevelGas(2500)
	} else {
		// Pre-charge the minimum intrinsic gas so the per-tx scheduler delta
		// matches the receipt's gasUsed; the remaining (gas - TxGas) is added
		// in state_transition.go once the full intrinsic cost is known.
		evm.ConsumeTopLevelGas(ethparams.TxGas)
	}
	if err != nil {
		return nil, err
	}
	tx := c.txs[txIndex]
	txState := c.acquireTxnState()
	txState.Reset(c.runtime.BlockState, tx.Hash(), txIndex, workerID, snapshotVersion)
	remainingGas, err := c.remainingGas(workerID)
	if err != nil {
		c.releaseTxnState(txState)
		return nil, err
	}
	exec, err := c.runtime.ExecuteTx(ctx, workerID, txIndex, parsed, txState, evm, remainingGas)
	if err != nil {
		c.releaseTxnState(txState)
		return nil, err
	}
	return &txExecutionData{
		txState:  txState,
		exec:     exec,
		workerID: workerID,
	}, nil
}

func (c *executorCore) validateTx(ctx context.Context, txIndex int, data *txExecutionData, workerID int, validationSnapshotVersion parallel.ObjectVersion) (bool, error) {
	if txIndex < 0 || txIndex >= len(c.txs) {
		return false, fmt.Errorf("tx index %d out of range", txIndex)
	}
	if data == nil {
		return false, fmt.Errorf("tx %d has no execution data", txIndex)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return data.txState.ValidateTxn(validationSnapshotVersion, workerID)
}

func (c *executorCore) commitTx(txIndex int, data *txExecutionData, version parallel.ObjectVersion, commitWorkerID int) (*TxResult, error) {
	if txIndex < 0 || txIndex >= len(c.txs) {
		return nil, fmt.Errorf("tx index %d out of range", txIndex)
	}
	if data == nil || data.exec == nil {
		return nil, fmt.Errorf("tx %d has no execution result to commit", txIndex)
	}
	if data.exec.Err != nil {
		return &TxResult{Err: data.exec.Err}, nil
	}
	txGasLimit := c.txs[txIndex].Gas()
	remainingGas, err := c.remainingGas(data.workerID)
	if err != nil {
		return nil, err
	}
	if txGasLimit > remainingGas {
		return nil, fmt.Errorf("gas limit reached")
	}
	if _, err := c.consumeGas(data.workerID, data.exec.GasUsed); err != nil {
		return nil, err
	}
	cumulativeGasUsed := c.cumulativeGas.Add(data.exec.GasUsed)
	if err := data.txState.CommitTxn(version, commitWorkerID); err != nil {
		return nil, err
	}
	receipt := c.runtime.BuildReceipt(txIndex, data.txState, data.exec, cumulativeGasUsed)
	c.AddTopLevelGas(commitWorkerID, 1)
	return &TxResult{Receipt: receipt}, nil
}

func (c *executorCore) writeBack() error {
	return c.runtime.WriteBack()
}

func (c *executorCore) releaseExecutionData(data *txExecutionData) {
	if data == nil {
		return
	}
	c.releaseTxnState(data.txState)
}

func (c *executorCore) acquireTxnState() parallel.TxnState {
	return c.txStatePool.Get().(parallel.TxnState)
}

func (c *executorCore) releaseTxnState(txState parallel.TxnState) {
	if txState == nil {
		return
	}
	txState.Reset(nil, common.Hash{}, 0, 0, parallel.ERROR_VERSION)
	c.txStatePool.Put(txState)
}

func (c *executorCore) initWorkerEVMs() error {
	placeholder := c.runtime.TxnStateFactory(c.runtime.BlockState, common.Hash{}, 0, 0, parallel.ERROR_VERSION)
	for workerID := range c.evmByWorker {
		evm, err := c.runtime.NewWorkerEVM(workerID, placeholder)
		if err != nil {
			return err
		}
		c.evmByWorker[workerID] = evm
	}
	return nil
}

func (c *executorCore) acquireWorkerEVM(workerID int) (*vm.EVM, error) {
	if workerID < 0 || workerID >= len(c.evmByWorker) {
		return nil, fmt.Errorf("worker ID %d out of range [0,%d)", workerID, len(c.evmByWorker))
	}
	evm := c.evmByWorker[workerID]
	if evm == nil {
		return nil, fmt.Errorf("worker EVM for worker %d not initialized", workerID)
	}
	return evm, nil
}

func (c *executorCore) workerCount() int {
	return len(c.evmByWorker)
}

// workerGasConsumed exposes the worker EVM's cumulative top-level gas signal to
// schedulers that need to make deterministic task-selection decisions.
func (c *executorCore) workerGasConsumed(workerID int) (uint64, error) {
	evm, err := c.acquireWorkerEVM(workerID)
	if err != nil {
		return 0, err
	}
	return evm.TopLevelGasConsumed(), nil
}

// AddTopLevelGas implements parallel.WorkerGasMeter. It advances the worker
// EVM's cumulative top-level gas counter by delta, making validation and commit
// work visible to the deterministic scheduler's gas-ordering signal.
func (c *executorCore) AddTopLevelGas(workerID int, delta uint64) error {
	evm, err := c.acquireWorkerEVM(workerID)
	if err != nil {
		return err
	}
	evm.ConsumeTopLevelGas(delta)
	return nil
}

func (c *executorCore) remainingGas(workerID int) (uint64, error) {
	return c.gasAdmission.RemainingGas(workerID)
}

func (c *executorCore) consumeGas(workerID int, gasUsed uint64) (uint64, error) {
	return c.gasAdmission.ConsumeGas(workerID, gasUsed)
}
