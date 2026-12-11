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
	txState parallel.TxnState
	exec    *ExecutionResult
	// workerID identifies the worker EVM that produced exec and whose
	// TopLevelGasConsumed advanced as a result.
	workerID int
	// stipendCount is the number of value-transferring CALL/CALLCODE opcodes
	// observed during this execution. Each such opcode adds
	// params.CallStipend = 2300 of "free" gas to the child's local pool that
	// the parent never pays for, but which still flows through the worker
	// EVM's TopLevelGasConsumed counter via the child's UseGas. Tracked so
	// commitTx can refund the inflation into perWorkerGasAdmission once
	// the receipt has been built.
	stipendCount uint64
	// deferredGas is the gas this execution consumed without advancing the
	// worker EVM's TopLevelGasConsumed: part of its intrinsic gas and of the
	// gas of its SSTOREs, LOGs and code deposits. executeTx has already charged
	// it to the gas admission; it is recorded here for executors that need to
	// know how much of a worker's budget an execution used beyond its clock
	// (the prebuilt-schedule executor does). Always zero unless the executor
	// splits gas cost (see executorCore.splitGasCost).
	deferredGas uint64
}

type gasAdmission interface {
	RemainingGas(workerID int) (uint64, error)
	// ConsumeGas is called when a transaction commits, with the transaction's
	// gas limit and the gas it used, for the worker that executed it. An
	// admission that only learns of a transaction's gas at commit admits and
	// charges it here; one that has charged it already does nothing.
	ConsumeGas(workerID int, txGasLimit, gasUsed uint64) (uint64, error)
	// RefundGas credits gas back to the admission for the given worker, so
	// that this much of what its clock counts does not count against its
	// budget. It is used where a worker's clock advances by gas that must not
	// count:
	//   - to undo the EIP-150 CallStipend inflation, which the prebuilt-schedule
	//     scheduler has already reserved for via the policy-side scheduler-clock
	//     metadata: by commitTx, and by the deterministic BlockSTM executor
	//     after every execution attempt instead;
	//   - by the deterministic BlockSTM executor for its fast-forward jumps;
	//   - by the prebuilt-schedule executor for idle spans that stand in for
	//     deferred gas.
	RefundGas(workerID int, gas uint64) error
	// DeferGas accounts for gas that an execution on the given worker consumed
	// without advancing the worker EVM's top-level gas counter. It is called
	// once at the end of every execution attempt, and the gas stays charged even
	// if the attempt is later invalidated and the transaction re-executed.
	DeferGas(workerID int, gas uint64) error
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

// ConsumeGas admits a transaction against the shared pool and charges it. As
// for a block's gas pool, the transaction's whole gas limit has to fit in what
// the transactions before it left, although only the gas it used is consumed.
func (g *sharedGasAdmission) ConsumeGas(_ int, txGasLimit, gasUsed uint64) (uint64, error) {
	for {
		remaining := g.remaining.Load()
		if txGasLimit > remaining || gasUsed > remaining {
			return 0, fmt.Errorf("gas limit reached")
		}
		remainingAfter := remaining - gasUsed
		if g.remaining.CompareAndSwap(remaining, remainingAfter) {
			return remainingAfter, nil
		}
	}
}

func (g *sharedGasAdmission) RefundGas(_ int, gas uint64) error {
	if gas == 0 {
		return nil
	}
	g.remaining.Add(gas)
	return nil
}

// DeferGas is a no-op for the shared admission controller. It consumes each
// transaction's consensus gas at commit (ConsumeGas), which includes whatever
// the worker's gas clock skipped, so there is nothing left to account for.
func (g *sharedGasAdmission) DeferGas(_ int, _ uint64) error {
	return nil
}

// perWorkerGasAdmission derives each worker's remaining gas budget from the
// worker EVM's top-level gas counter minus any gas refunded via RefundGas.
// The refund channel is what keeps the budget aligned with consensus-side
// gas usage when the scheduler-clock view of consumption (which counts
// EIP-150 CallStipend inflation) is allowed to drift higher than
// receipt.GasUsed.
//
// DeferGas is the channel for the opposite drift: gas that executions consumed
// but that the scheduler clock did not count. It cannot be added to the clock
// without disturbing the schedule, so it lowers the worker's gas limit
// instead, as if the worker consumed it at the very end of its timeline:
//
//	remaining = (initialGas - deferred) - (consumed - refunded)
//
// A transaction is admitted once, when a worker starts executing it: its whole
// gas limit has to fit in the worker's remaining gas then (executeTx hands
// that to ExecuteTx as the gas pool). It cannot use more than its limit, so
// the worker's budget cannot be overrun afterwards and nothing is checked
// again at commit.
//
// A consequence of deferral is that workers which a scheduler keeps level by
// their clocks no longer use their budgets evenly: deferred gas is off the
// clock, so one worker can end up carrying most of the deferred gas of a
// block. The worker with the least gas on its clock, which is the one the
// scheduler gives the next transaction to, is then not the one with the most
// budget left, and has less room than an even split would leave it for the gas
// of executions that are later rejected. See
// doc/deferred_sstore_worker_gas_design.md.
type perWorkerGasAdmission struct {
	core        *executorCore
	initialGas  uint64
	workerCount int
	refunded    []atomic.Uint64
	deferred    []atomic.Uint64
}

func newPerWorkerGasAdmission(workerCount int, initialGas uint64) *perWorkerGasAdmission {
	if workerCount <= 0 {
		workerCount = 1
	}
	return &perWorkerGasAdmission{
		initialGas:  initialGas,
		workerCount: workerCount,
		refunded:    make([]atomic.Uint64, workerCount),
		deferred:    make([]atomic.Uint64, workerCount),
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
	refunded := g.refunded[workerID].Load()
	if refunded > consumed {
		// Refunds can run ahead of the clock: the prebuilt-schedule executor
		// refunds the idle gas that stands in for deferred gas just before it
		// advances the clock over it (advanceToScheduledStart), and this may
		// be read in between. Count nothing as consumed then, rather than
		// letting the subtraction below wrap around.
		refunded = consumed
	}
	netConsumed := consumed - refunded
	// Deferred gas lowers the worker's limit rather than advancing its clock.
	deferred := g.deferred[workerID].Load()
	if deferred > g.initialGas || netConsumed > g.initialGas-deferred {
		return 0, fmt.Errorf("gas limit reached")
	}
	return g.initialGas - deferred - netConsumed, nil
}

// ConsumeGas is a no-op for the per-worker admission controller. The worker
// EVM's top-level gas counter, together with the gas that executeTx handed to
// DeferGas, already accounts for everything an execution consumed, so a
// separate charge at commit time would double-count.
//
// Nor is the transaction's gas limit checked against the worker's remaining
// gas again. It was when the execution started. By commit the worker has been
// charged for what the transaction used, and possibly for transactions it has
// run since, so requiring the whole gas limit to remain at that point would
// ask for room the transaction does not need. The worker may also be busy
// executing, in which case what it has left depends on how far it has got.
//
// The returned remaining gas is not meaningful and always zero.
func (g *perWorkerGasAdmission) ConsumeGas(workerID int, _, _ uint64) (uint64, error) {
	return 0, g.checkWorkerID(workerID)
}

// RefundGas credits gas back to the worker's admission budget. Used by
// commitTx to compensate for the EIP-150 CallStipend inflation that the
// worker EVM's TopLevelGasConsumed accumulated but the consensus receipt
// did not, and by executors whose clocks jump over gas that no execution
// consumed (see gasAdmission.RefundGas).
func (g *perWorkerGasAdmission) RefundGas(workerID int, gas uint64) error {
	if gas == 0 {
		return nil
	}
	if err := g.checkWorkerID(workerID); err != nil {
		return err
	}
	g.refunded[workerID].Add(gas)
	return nil
}

// DeferGas lowers the worker's gas limit by gas that an execution consumed
// without advancing the worker EVM's top-level gas counter.
func (g *perWorkerGasAdmission) DeferGas(workerID int, gas uint64) error {
	if gas == 0 {
		return nil
	}
	if err := g.checkWorkerID(workerID); err != nil {
		return err
	}
	g.deferred[workerID].Add(gas)
	return nil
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
	if err != nil {
		return nil, err
	}
	switch {
	case evm.SplitsGasCost():
		// Pre-charge the clock gas that every transaction's intrinsic gas has.
		// state_transition.go charges the rest of its clock gas, and defers the
		// rest of the intrinsic gas, once the full intrinsic cost is known (see
		// parallel.IntrinsicClockGas), so that the per-tx scheduler delta plus
		// the gas the execution deferred matches the receipt's gasUsed.
		evm.ConsumeTopLevelGas(parallel.IntrinsicBaseClockGas)
	case vm.AlignSchedulerGasWithExecutionTime:
		evm.ConsumeTopLevelGas(2500)
	default:
		// Pre-charge the minimum intrinsic gas so the per-tx scheduler delta
		// matches the receipt's gasUsed; the remaining (gas - TxGas) is added
		// in state_transition.go once the full intrinsic cost is known.
		evm.ConsumeTopLevelGas(ethparams.TxGas)
	}
	tx := c.txs[txIndex]
	txState := c.acquireTxnState()
	txState.Reset(c.runtime.BlockState, tx.Hash(), txIndex, workerID, snapshotVersion)
	remainingGas, err := c.remainingGas(workerID)
	if err != nil {
		c.releaseTxnState(txState)
		return nil, err
	}
	preStipendCount := evm.ValueTransferCallStipendCount()
	preDeferredGas := evm.DeferredTopLevelGas()
	exec, err := c.runtime.ExecuteTx(ctx, workerID, txIndex, parsed, txState, evm, remainingGas)
	// Account for the gas the execution deferred as soon as it ends, whatever
	// its outcome: the worker did consume it, and it is not given back if the
	// attempt is dropped or re-executed. Always zero unless the executor opted
	// its worker EVMs in through splitGasCost.
	deferredGas := evm.DeferredTopLevelGas() - preDeferredGas
	if deferErr := c.gasAdmission.DeferGas(workerID, deferredGas); deferErr != nil && err == nil {
		err = deferErr
	}
	if err != nil {
		c.releaseTxnState(txState)
		return nil, err
	}
	return &txExecutionData{
		txState:      txState,
		exec:         exec,
		workerID:     workerID,
		stipendCount: evm.ValueTransferCallStipendCount() - preStipendCount,
		deferredGas:  deferredGas,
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
	if _, err := c.consumeGas(data.workerID, c.txs[txIndex].Gas(), data.exec.GasUsed); err != nil {
		return nil, err
	}
	cumulativeGasUsed := c.cumulativeGas.Add(data.exec.GasUsed)
	if err := data.txState.CommitTxn(version, commitWorkerID); err != nil {
		return nil, err
	}
	receipt := c.runtime.BuildReceipt(txIndex, data.txState, data.exec, cumulativeGasUsed)
	// Refund the EIP-150 CallStipend inflation. The policy/schedule already
	// reserved the worst-case 2300 per stipend (so the worker's
	// TopLevelGasConsumed advances enough to match the scheduled position),
	// but consensus-side gas (receipt.GasUsed) never includes the stipend.
	// Refunding into the admission keeps the per-worker budget aligned with
	// receipt-side accumulation rather than the scheduler-clock view.
	if data.stipendCount > 0 {
		if err := c.gasAdmission.RefundGas(data.workerID, data.stipendCount*ethparams.CallStipend); err != nil {
			return nil, err
		}
	}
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

// splitGasCost opts every worker EVM into splitting the gas cost of SSTORE,
// LOG0-LOG4, code deposits and transactions' intrinsic gas between clock gas
// and deferred gas (see vm.EVM.SplitGasCost). Consensus gas is unaffected.
//
// The executors that call this schedule by the worker gas clock, so the clock
// should track the time a worker spends executing. The consensus prices of
// these do not. Executing an SSTORE is an in-memory write that takes a few
// times as long as a storage read, while most of its gas pays for trie work
// done after the block has executed; with the split an SSTORE advances the
// worker's clock as three SLOADs of the same slot would, or by its price if
// that is less: by three times the price of a warm read for a slot the
// transaction has already touched, and of a cold one for a slot it has not,
// which the SSTORE has to read from state. Executing a LOG builds an
// in-memory log record, while most of its gas pays for topics and data kept in
// receipts; it advances the clock by its memory expansion plus a calibrated
// estimate of that build. Depositing a created contract's code hands it to the
// state, while most of its gas pays for writing it to the database; it
// advances the clock by 0.6% of its price. Of a transaction's intrinsic gas,
// which mostly pays for handling the transaction outside the block's
// execution, executeTx and the state transition charge the clock with
// parallel.IntrinsicClockGas. executeTx charges the rest of each price
// against the worker's budget when the execution ends, through
// gasAdmission.DeferGas.
//
// Only executors that schedule by the worker gas clock call this, right after
// constructing the core and before any worker runs. For every other executor
// the worker EVMs keep counting all of it in full and never defer any.
func (c *executorCore) splitGasCost() {
	for _, evm := range c.evmByWorker {
		if evm != nil {
			evm.SplitGasCost()
		}
	}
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

// beginOpLatencyTask starts timing a task that workerID is about to run, if
// per-instruction latency profiling is enabled; see [vm.OpLatencyTask]. It
// returns the zero task, which does nothing, otherwise.
func (c *executorCore) beginOpLatencyTask(workerID int) vm.OpLatencyTask {
	if !vm.OpLatencyProfilingEnabled() {
		return vm.OpLatencyTask{}
	}
	evm, err := c.acquireWorkerEVM(workerID)
	if err != nil {
		// The task fails on its own.
		return vm.OpLatencyTask{}
	}
	return evm.BeginOpLatencyTask()
}

// collectOpLatencyTxRows keeps rows, the tally of the transaction at txIndex,
// to be written out with the block that workerID executes; see
// [vm.CollectOpLatencyTxRows].
func (c *executorCore) collectOpLatencyTxRows(workerID, txIndex int, rows *vm.OpLatencyTxRows) {
	if rows == nil {
		return
	}
	evm, err := c.acquireWorkerEVM(workerID)
	if err != nil {
		rows.Release()
		return
	}
	vm.CollectOpLatencyTxRows(evm.Context.BlockNumber.Uint64(), txIndex, rows)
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

func (c *executorCore) consumeGas(workerID int, txGasLimit, gasUsed uint64) (uint64, error) {
	return c.gasAdmission.ConsumeGas(workerID, txGasLimit, gasUsed)
}
