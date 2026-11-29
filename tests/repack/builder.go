package repack

import (
	"fmt"
	"math"
	"math/big"

	"github.com/ava-labs/avalanchego/graft/coreth/consensus"
	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/customheader"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/customtypes"
	"github.com/ava-labs/avalanchego/graft/evm/constants"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/consensus/misc/eip4844"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/log"
)

const defaultRepackedBlockGapSeconds = 1200

// BuildOptions configures emitted repacked block materialization.
type BuildOptions struct {
	BlockWriter BlockWriter
}

type EmittedBlock struct {
	Packed   *PackedBlock
	Schedule *blockexecutor.Schedule
	Block    *types.Block
	// DependencyDAG is the block's read-after-write dependency graph over
	// Packed.Txs (BuildDependencyDAG), present only when the builder was asked
	// for it (SetEmitDependencyDAG); nil otherwise.
	DependencyDAG *blockexecutor.DependencyDAG
	// Forced is false when the policy itself emitted this block during candidate
	// processing (PushCandidate — the block filled up: a "natural" emission), and
	// true when the builder force-sealed the open block via ForceEmitCurrent at a
	// boundary flush (max-age: a declined stale pending transaction needed the
	// room, or under EmissionMaxAgeAll a stale transaction was in it; lookahead
	// barrier: every L-th boundary) or at Finish. Natural emissions triggered
	// inside a boundary flush stay false. A block the policy seals while the
	// builder is topping it off from the filler source, inside a force-emit, is
	// also true: that seal was builder-initiated (see fillFromSource).
	Forced bool
}

// TxnBatchAssembler is the execution/materialization adapter used by
// TxnBatchBuilder. Repack uses a chain-backed assembler; synthetic generators
// such as microbench can provide their own implementation over generated
// transaction streams.
//
// EmitCurrent receives the policy's full output: the packed block, and the
// matching schedule for schedule-producing policies (nil otherwise).
type TxnBatchAssembler interface {
	ObserveCandidate(tx *types.Transaction, batchID uint64, sequence uint64) (Candidate, error)
	CommitCandidate(candidate Candidate) error
	SetCurrentBlockGasLimit(gasLimit uint64) error
	CurrentBlockGasLimit() uint64
	// CurrentBlockHeight is the height of the block currently under
	// construction (the one the next EmitCurrent would seal). It is recorded as
	// Candidate.ArrivalHeight when a transaction is first observed.
	CurrentBlockHeight() uint64
	EmitCurrent(packed *PackedBlock, schedule *blockexecutor.Schedule) (*types.Block, error)
	Close() error
}

// DependencyDAGAssembler is an optional TxnBatchAssembler extension for
// assemblers that persist the block's dependency DAG next to the block. When
// the builder was asked to emit DAGs (SetEmitDependencyDAG) and the assembler
// implements it, the builder calls EmitCurrentWithDAG instead of EmitCurrent;
// an assembler without it still gets EmitCurrent, and the DAG is only
// reported on EmittedBlock. The chain-backed packedBlockBuilder implements it.
type DependencyDAGAssembler interface {
	EmitCurrentWithDAG(packed *PackedBlock, schedule *blockexecutor.Schedule, dag *blockexecutor.DependencyDAG) (*types.Block, error)
}

// TxnBatchBuilder packs an incoming transaction stream into emitted blocks.
// The stream can come from source-chain blocks, synthetic microbench generation,
// or any other producer. A pluggable emissionStrategy decides what each batch
// boundary (EndTxnBatch) does: the default maxAgeEmission force-emits the
// deferred transactions that have waited the maximum number of source batches
// (or, under EmissionMaxAgeAll, any transaction that old); the original
// lookaheadEmission barrier is selectable via SetEmissionMode, and the
// microbench's per-batch strategy force-emits per batch and drops expired
// pending transactions.
type TxnBatchBuilder struct {
	policy  Policy
	builder TxnBatchAssembler
	// emission decides when a batch boundary emits a block and what (if anything)
	// is dropped. Defaults to maxAgeEmission (age-bounded force-emit, no drop).
	emission emissionStrategy
	// lookaheadBatches is the window given to the constructor, kept so
	// SetEmissionMode can construct any rebuild-path strategy from it.
	lookaheadBatches uint
	// onDrop, when non-nil, is invoked once per sender whose pending chain a
	// drop-enabled emission strategy (perBatchEmission) evicts at a batch
	// boundary, with that sender's lowest dropped nonce (its next valid nonce).
	// nil and inert on the rebuild path; the microbench wires it to rewind a
	// dropped sender's generator nonce so it keeps producing contiguous txns.
	onDrop func(common.Address, uint64)
	// capture, when non-nil, records each candidate's first observation so the
	// stream can be replayed offline against other policies. See capture.go.
	capture *CaptureWriter
	// pending owns every deferred candidate and the rule that a sender's
	// transactions are committed in global source — i.e. nonce — order: a
	// sender explicitly orders its own transactions, so the repacker must never
	// commit them out of that order (a real validator would reject the block).
	// See pendingQueue.
	pending *pendingQueue
	// currentBlockOldestBatch is the smallest origin batch (Candidate.BatchID)
	// among the transactions committed into the current (open) block, or
	// math.MaxUint64 when it is empty. Every include passes through
	// pushCandidate and every emission through emitPackedBlock, so the builder
	// can track it without policy support. See hasStale.
	currentBlockOldestBatch uint64
	// nextSequence is the Candidate.Sequence the next ProcessTx assigns, or the
	// next filler is stamped with on its first offer: a counter of transactions
	// fed or offered so far. Callers feed batches in nondecreasing order and each
	// batch's transactions in index order, so among stream transactions it
	// increases in (batch, index) order and is the single-number form of that
	// pair. Fillers draw from the same counter (they need a unique sequence), so
	// stream sequences may have gaps.
	nextSequence uint64
	// fillers, when non-nil, supplies filler transactions that top off the open
	// block right before it is force-emitted (SetFillerSource, fillFromSource,
	// doc/done/filler_injection_design.md). The builder pulls from it inside the fill
	// and reports each outcome; it holds no fillers of its own, and the source is
	// kept apart from pending: a filler that is never placed must not block a
	// real sender, count toward pending.len(), or be aged or TTL-evicted.
	fillers FillerSource
	// openBlockHashes holds the hashes of the transactions committed into the
	// open block (added in pushCandidate, cleared in emitPackedBlock). A filler
	// that replicates an on-chain transaction shares its hash, and two equal
	// hashes in one block break the serial re-executor, which keys logs by
	// transaction hash; the fill skips a filler whose hash is already present.
	openBlockHashes map[common.Hash]struct{}
	// fill counts what the current fillFromSource call did, for its log line.
	fill fillStats
	// emitDependencyDAG, when set (SetEmitDependencyDAG), makes emitPackedBlock
	// build each emitted block's dependency DAG from the packed transactions'
	// access sets, report it on EmittedBlock and hand it to the assembler
	// (DependencyDAGAssembler) for storage. Off by default: a run that is not
	// replayed under the informed executor pays nothing and its outputs are
	// unchanged.
	emitDependencyDAG bool
}

// SetEmitDependencyDAG turns per-block dependency DAG emission on or off
// (pack -emit-dag). See TxnBatchBuilder.emitDependencyDAG.
func (b *TxnBatchBuilder) SetEmitDependencyDAG(enabled bool) {
	b.emitDependencyDAG = enabled
}

// SetCapture attaches a capture writer that records the candidate stream as it
// is first observed. Pass nil to disable.
func (b *TxnBatchBuilder) SetCapture(capture *CaptureWriter) {
	b.capture = capture
}

// SetPendingOrder selects the order deferred candidates are retried (default
// FIFO). Per-sender order is preserved under any setting (see PendingOrder).
func (b *TxnBatchBuilder) SetPendingOrder(order PendingOrder) {
	b.pending.order = order
}

// SetPerBatchEmission switches the builder to per-batch emission with TTL drop:
// every EndTxnBatch emits at most one block (the per-slot service cap — force-
// emitting the open block unless the policy already emitted one mid-window) and
// evicts pending transactions that have waited more than ttl batches. This is the
// microbench's steady-state feeding mode; the rebuild-path strategies (see
// SetEmissionMode) are unaffected.
func (b *TxnBatchBuilder) SetPerBatchEmission(ttl uint64) {
	b.emission = newPerBatchEmission(ttl)
}

// SetOnDrop registers a callback invoked once per sender whose pending chain a
// drop-enabled emission strategy evicts at a batch boundary, with that sender's
// lowest dropped nonce (its next valid nonce). The microbench uses it to rewind a
// dropped sender's generator nonce so it keeps producing contiguous nonces.
// Pass nil to disable.
func (b *TxnBatchBuilder) SetOnDrop(fn func(common.Address, uint64)) {
	b.onDrop = fn
}

// packedBlockBuilder owns the live state of the repacked block currently under construction.
type packedBlockBuilder struct {
	config      *params.ChainConfig
	sourceChain *core.BlockChain
	parent      *types.Block
	engine      consensus.Engine
	blockWriter BlockWriter
	chainView   *repackedChainView
	executor    *Executor

	statedb    *state.StateDB
	blockState parallel.BlockState
	header     *types.Header
	evm        *vm.EVM
	usedGas    uint64
	txs        []*types.Transaction
	receipts   types.Receipts
}

// newPackedBlockBuilder creates a live repacked block builder rooted at the supplied parent block.
func newPackedBlockBuilder(
	config *params.ChainConfig,
	sourceChain *core.BlockChain,
	parent *types.Block,
	engine consensus.Engine,
	opts *BuildOptions,
) (*packedBlockBuilder, error) {
	if config == nil {
		return nil, fmt.Errorf("nil chain config")
	}
	if sourceChain == nil {
		return nil, fmt.Errorf("nil source chain")
	}
	if parent == nil {
		return nil, fmt.Errorf("nil parent block")
	}
	if engine == nil {
		return nil, fmt.Errorf("nil consensus engine")
	}
	builder := &packedBlockBuilder{
		config:      config,
		sourceChain: sourceChain,
		parent:      parent,
		engine:      engine,
		executor:    NewExecutor(sourceChain),
	}
	if opts != nil {
		builder.blockWriter = opts.BlockWriter
	}
	builder.chainView = newRepackedChainView(sourceChain, config, parent, engine)
	if err := builder.beginBlock(); err != nil {
		return nil, err
	}
	return builder, nil
}

// NewChainTxnBatchBuilder creates a stream builder backed by live Coreth chain state.
func NewChainTxnBatchBuilder(
	config *params.ChainConfig,
	sourceChain *core.BlockChain,
	parent *types.Block,
	engine consensus.Engine,
	policy Policy,
	lookaheadBatches uint,
	opts *BuildOptions,
) (*TxnBatchBuilder, error) {
	if policy == nil {
		return nil, fmt.Errorf("nil policy")
	}
	builder, err := newPackedBlockBuilder(config, sourceChain, parent, engine, opts)
	if err != nil {
		return nil, err
	}
	return NewTxnBatchBuilder(policy, builder, lookaheadBatches), nil
}

func NewTxnBatchBuilder(policy Policy, builder TxnBatchAssembler, lookaheadBatches uint) *TxnBatchBuilder {
	return &TxnBatchBuilder{
		policy:                  policy,
		builder:                 builder,
		emission:                newMaxAgeEmission(lookaheadBatches, scopePending),
		lookaheadBatches:        lookaheadBatches,
		pending:                 newPendingQueue(PendingFIFO),
		currentBlockOldestBatch: math.MaxUint64,
		openBlockHashes:         make(map[common.Hash]struct{}),
	}
}

// SetEmissionMode selects the rebuild-path boundary strategy: EmissionMaxAge
// (the default), EmissionMaxAgeAll, or EmissionLookahead (the original periodic
// barrier). All use the lookaheadBatches window given to the constructor. Call
// it before the first ProcessTx; switching mid-stream would reset the barrier's
// boundary count.
func (b *TxnBatchBuilder) SetEmissionMode(mode EmissionMode) error {
	switch mode {
	case EmissionMaxAge:
		b.emission = newMaxAgeEmission(b.lookaheadBatches, scopePending)
	case EmissionMaxAgeAll:
		b.emission = newMaxAgeEmission(b.lookaheadBatches, scopeAll)
	case EmissionLookahead:
		b.emission = newLookaheadEmission(b.lookaheadBatches)
	default:
		return fmt.Errorf("unknown emission mode %v", mode)
	}
	return nil
}

// Close flushes and closes any optional output writer owned by the builder.
func (b *packedBlockBuilder) Close() error {
	var firstErr error
	if b == nil {
		return nil
	}
	if b.blockWriter != nil {
		if err := b.blockWriter.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		b.blockWriter = nil
	}
	return firstErr
}

func (b *TxnBatchBuilder) Close() error {
	if b == nil {
		return nil
	}
	if b.builder == nil {
		return nil
	}
	return b.builder.Close()
}

// ObserveCandidate speculatively executes a transaction against the current repacked block state.
func (b *packedBlockBuilder) ObserveCandidate(tx *types.Transaction, batchID uint64, sequence uint64) (Candidate, error) {
	if b == nil {
		return Candidate{}, fmt.Errorf("nil packed block builder")
	}
	if b.executor == nil {
		return Candidate{}, fmt.Errorf("nil executor")
	}
	return b.executor.ObserveCandidate(
		b.header,
		b.evm,
		b.blockState,
		b.usedGas,
		tx,
		batchID,
		sequence,
		len(b.txs),
	)
}

// CommitCandidate applies an included candidate into the current in-progress block state.
func (b *packedBlockBuilder) CommitCandidate(candidate Candidate) error {
	if b == nil {
		return fmt.Errorf("nil packed block builder")
	}
	if candidate.txState == nil {
		return fmt.Errorf("candidate %s missing tx state", candidate.Tx.Hash())
	}
	if candidate.receipt == nil {
		return fmt.Errorf("candidate %s missing receipt", candidate.Tx.Hash())
	}
	if err := candidate.txState.CommitTxn(candidate.Sequence, 0); err != nil {
		return fmt.Errorf("commit candidate %s: %w", candidate.Tx.Hash(), err)
	}
	b.txs = append(b.txs, candidate.Tx)
	b.receipts = append(b.receipts, cloneReceipt(candidate.receipt))
	b.usedGas += candidate.receipt.GasUsed
	b.header.GasUsed = b.usedGas
	return nil
}

// EmitCurrent finalizes, commits, and optionally writes the current repacked
// block and matching schedule.
func (b *packedBlockBuilder) EmitCurrent(packed *PackedBlock, schedule *blockexecutor.Schedule) (*types.Block, error) {
	return b.EmitCurrentWithDAG(packed, schedule, nil)
}

// EmitCurrentWithDAG is EmitCurrent that also writes the block's dependency
// DAG, when one is given, next to the block and schedule (DependencyDAGAssembler).
func (b *packedBlockBuilder) EmitCurrentWithDAG(packed *PackedBlock, schedule *blockexecutor.Schedule, dag *blockexecutor.DependencyDAG) (*types.Block, error) {
	if b == nil {
		return nil, fmt.Errorf("nil packed block builder")
	}
	if len(b.txs) == 0 {
		return nil, nil
	}
	if err := b.applyPackedOrder(packed); err != nil {
		return nil, err
	}
	if err := b.blockState.WriteBack(true); err != nil {
		return nil, fmt.Errorf("write back block state: %w", err)
	}
	block, err := b.engine.FinalizeAndAssemble(b.chainView, b.header, b.parent.Header(), b.statedb, b.txs, nil, b.receipts)
	if err != nil {
		return nil, fmt.Errorf("finalize and assemble block %d: %w", b.header.Number.Uint64(), err)
	}
	logs := make([]*types.Log, 0)
	for _, receipt := range b.receipts {
		logs = append(logs, receipt.Logs...)
	}
	if err := b.sourceChain.WriteBlockAndSetHead(block, b.parent.Root(), b.receipts, logs, b.statedb); err != nil {
		return nil, fmt.Errorf("write block %d: %w", block.NumberU64(), err)
	}
	if err := b.sourceChain.Accept(block); err != nil {
		return nil, fmt.Errorf("accept block %d into source chain: %w", block.NumberU64(), err)
	}
	if b.blockWriter != nil {
		if err := b.blockWriter.WriteBlock(block, schedule, dag); err != nil {
			return nil, fmt.Errorf("write block %d: %w", block.NumberU64(), err)
		}
	}

	b.parent = block
	b.chainView.AddBlock(block)
	if err := b.beginBlock(); err != nil {
		return nil, err
	}
	return block, nil
}

// applyPackedOrder reorders the live builder's tx list and receipts to match
// the order the policy chose for the emitted block, recomputing
// CumulativeGasUsed and TransactionIndex from that order. For the cross-worker
// policy the policy's order is "block tx list == V-position
// (commit) order", so the resulting CumulativeGasUsed is summed in V-position
// order — not in the order txs were actually executed by the deterministic
// scheduler. The consensus contract only requires that receipts and txs share
// an order, which is preserved; consumers that need execution-order gas
// progression must derive it from the schedule, not from the receipts.
func (b *packedBlockBuilder) applyPackedOrder(packed *PackedBlock) error {
	if packed == nil {
		return nil
	}
	if len(packed.Txs) != len(b.txs) {
		return fmt.Errorf("mismatch between policy-packed tx count %d and committed tx count %d", len(packed.Txs), len(b.txs))
	}
	orderedTxs := make([]*types.Transaction, 0, len(packed.Txs))
	orderedReceipts := make(types.Receipts, 0, len(packed.Txs))
	var cumulativeGas uint64
	for i, packedTx := range packed.Txs {
		candidate := packedTx.Candidate
		if candidate.Tx == nil {
			return fmt.Errorf("packed tx at index %d missing transaction", i)
		}
		if candidate.receipt == nil {
			return fmt.Errorf("candidate %d missing receipt", candidate.Sequence)
		}
		receipt := cloneReceipt(candidate.receipt)
		cumulativeGas += receipt.GasUsed
		receipt.CumulativeGasUsed = cumulativeGas
		receipt.TransactionIndex = uint(i)
		for _, txLog := range receipt.Logs {
			if txLog != nil {
				txLog.TxIndex = uint(i)
			}
		}
		orderedTxs = append(orderedTxs, candidate.Tx)
		orderedReceipts = append(orderedReceipts, receipt)
	}
	b.txs = orderedTxs
	b.receipts = orderedReceipts
	b.usedGas = cumulativeGas
	if b.header != nil {
		b.header.GasUsed = cumulativeGas
	}
	return nil
}

// setCurrentBlockGasLimit updates the gas limit of the block currently under
// construction.
//
// Caveat: this may raise the block gas limit after earlier txs in the same
// block were already speculatively executed. We currently allow that as a
// research approximation, even though it means those earlier txs were observed
// under a smaller block-gas-limit context than the final emitted block.
func (b *packedBlockBuilder) SetCurrentBlockGasLimit(gasLimit uint64) error {
	if b == nil {
		return fmt.Errorf("nil packed block builder")
	}
	if b.header == nil {
		return fmt.Errorf("nil current header")
	}
	b.header.GasLimit = gasLimit
	return nil
}

func (b *packedBlockBuilder) CurrentBlockGasLimit() uint64 {
	return b.header.GasLimit
}

func (b *packedBlockBuilder) CurrentBlockHeight() uint64 {
	return b.header.Number.Uint64()
}

// ProcessTx feeds the next transaction of source batch batchID, where index is
// its position within that batch. Batches must be fed in nondecreasing batchID
// order and each batch's transactions in index order (see EndTxnBatch). The
// builder assigns the transaction its Candidate.Sequence from a counter shared
// with fillers, which therefore orders stream transactions by (batch, index).
func (b *TxnBatchBuilder) ProcessTx(tx *types.Transaction, batchID uint64, index int) ([]*EmittedBlock, error) {
	if b == nil {
		return nil, fmt.Errorf("nil transaction batch builder")
	}
	if b.builder == nil {
		return nil, fmt.Errorf("nil packed block builder")
	}
	sequence := b.nextSequence
	b.nextSequence++
	entry := pendingEntry{
		tx:            tx,
		batchID:       batchID,
		sequence:      sequence,
		sourceIndex:   index,
		arrivalHeight: b.builder.CurrentBlockHeight(),
	}
	candidate, err := b.observeCandidate(entry, true)
	if err != nil {
		return nil, err
	}
	entry.sender = candidate.Sender

	// Per-slot service cap: once this window's block has been emitted, later
	// arrivals wait for the next window rather than starting a second block.
	// windowClosed is always false for the rebuild-path strategies; a candidate
	// the policy declines still goes to pending below, on every strategy.
	if b.emission.windowClosed() {
		b.pending.enqueue(entry)
		return nil, nil
	}

	// If the sender already has an outstanding transaction, this one must wait
	// behind it (nonce order) — don't even offer it to the policy.
	if b.pending.hasSender(candidate.Sender) {
		b.pending.enqueue(entry)
		return nil, nil
	}

	var out []*EmittedBlock
	emitted, included, err := b.pushCandidate(candidate, false)
	if err != nil {
		return nil, err
	}
	if !included {
		b.pending.enqueue(entry)
	}
	if emitted != nil {
		out = append(out, emitted)
		b.emission.notePolicyEmit()
		// Replay pending into the freshly opened block, unless the strategy just
		// closed the window (service cap) — then survivors wait for the next
		// boundary. retry=false: this is a fresh block that will keep receiving
		// stream transactions, so the policy's first-pass admission still applies
		// (very_bad re-defers RAW-clean candidates rather than packing them here).
		if !b.emission.windowClosed() {
			refilled, _, err := b.replayPending(replayOpts{})
			if err != nil {
				return nil, err
			}
			out = append(out, refilled...)
		}
	}
	return out, nil
}

// EndTxnBatch signals the end of a source batch (the discrete clock tick) and
// returns any blocks emitted as a result. batchID is the source/window
// identifier of the batch just fed. The default max-age strategy ages
// transactions by it and force-emits those that have waited too long, and
// drop-enabled strategies evict by it; the lookahead barrier counts boundaries
// and ignores the value. Callers must pass nondecreasing batch IDs to ProcessTx
// and call EndTxnBatch(H) with the ID H of the batch whose transactions were
// just processed.
func (b *TxnBatchBuilder) EndTxnBatch(batchID uint64) ([]*EmittedBlock, error) {
	if b == nil {
		return nil, fmt.Errorf("nil transaction batch builder")
	}
	return b.emission.endBatch(b, batchID)
}

func (b *TxnBatchBuilder) Finish() ([]*EmittedBlock, error) {
	if b == nil {
		return nil, fmt.Errorf("nil transaction batch builder")
	}
	return b.emission.finish(b)
}

func (b *TxnBatchBuilder) emitPackedBlock(packed *PackedBlock, schedule *blockexecutor.Schedule, forced bool) (*EmittedBlock, error) {
	if packed == nil {
		return nil, nil
	}
	// PackedBlock.LongestChain is set by the policy as it packs (cross-worker
	// reuses its priorWriteV bookkeeping; sequential_fill uses a small tracker).
	// The dependency DAG, when asked for, is built here from the same access
	// sets over the final packed order, so every policy gets one.
	var (
		dag   *blockexecutor.DependencyDAG
		block *types.Block
		err   error
	)
	if b.emitDependencyDAG {
		dag, err = BuildDependencyDAG(packed.Txs)
		if err != nil {
			return nil, fmt.Errorf("build dependency DAG for block %d: %w", b.builder.CurrentBlockHeight(), err)
		}
	}
	if dagAssembler, ok := b.builder.(DependencyDAGAssembler); ok && dag != nil {
		block, err = dagAssembler.EmitCurrentWithDAG(packed, schedule, dag)
	} else {
		block, err = b.builder.EmitCurrent(packed, schedule)
	}
	if err != nil {
		return nil, err
	}
	if block == nil {
		if len(packed.Txs) != 0 {
			return nil, fmt.Errorf("mismatch between policy-packed tx count %d and emitted empty block", len(packed.Txs))
		}
		return nil, nil
	}
	// The assembler has started a fresh, empty block.
	b.currentBlockOldestBatch = math.MaxUint64
	clear(b.openBlockHashes)
	log.Info("Emit new block", "height", block.NumberU64(), "txns", block.Transactions().Len(), "gasLimit", packed.GasLimit*b.policy.NumWorkers())
	if len(packed.Txs) != block.Transactions().Len() {
		return nil, fmt.Errorf("mismatch between policy-packed tx count %d and emitted block tx count %d", len(packed.Txs), block.Transactions().Len())
	}
	for i, packedTx := range packed.Txs {
		if packedTx.Candidate.Tx.Hash() != block.Transactions()[i].Hash() {
			return nil, fmt.Errorf("packed tx order mismatch at index %d: packed %s emitted %s", i, packedTx.Candidate.Tx.Hash(), block.Transactions()[i].Hash())
		}
	}
	return &EmittedBlock{
		Packed:        packed,
		Schedule:      schedule,
		Block:         block,
		DependencyDAG: dag,
		Forced:        forced,
	}, nil
}

// replayOpts selects how replayPending re-offers deferred candidates.
type replayOpts struct {
	// stopAfterEmit returns as soon as one block has been emitted.
	stopAfterEmit bool
	// retry re-offers through RetryPushCandidate instead of PushCandidate; only
	// valid when the policy implements PendingBeforeEmitFiller.
	retry bool
}

// replayPending retries pending entries in passes until replay stalls.
//
// A "progress" step is either:
// - including a previously pending tx into the current in-progress block, or
// - emitting a block caused by policy push behavior while replaying pending txs.
//
// The method is intentionally non-forcing: if replay can place txs into the
// current block but does not fill/emit it, it leaves that partial current block
// open for subsequent normal processing.
//
// When stopAfterEmit is true, replay returns as soon as one block has been
// emitted, leaving the remaining pending entries for a later replay. This
// enforces the per-batch one-block-per-slot service cap (perBatchEmission), the
// per-block replay of the max-age flush (replayPendingOneBlock), and
// drainFiller's per-block passes. The unbounded form (stopAfterEmit=false) is
// used by the non-filler Finish drain (drainCurrentAndPending) and lookahead
// barrier (drainLookaheadBoundary), which intentionally flush as many blocks as
// pending allows, and by ProcessTx's non-forcing refill of a fresh block after a
// natural emission.
//
// retry selects the policy entry point for each re-offered candidate (see
// pushCandidate): retry=true uses RetryPushCandidate and is reserved for the
// end-of-block top-off of the block that already deferred these candidates (the
// PendingBeforeEmitFiller pre-emit fill); the boundary flushes and the
// lookahead barrier also top off the block they leave open. ProcessTx's
// post-emission refill of a fresh block — which will keep receiving stream
// transactions — passes retry=false so the policy's first-pass admission still
// applies. fillFromSource uses retry=true for fillers, which were never
// deferred (see PendingBeforeEmitFiller). retry is only ever true when the
// policy implements PendingBeforeEmitFiller.
//
// It returns:
// - emitted blocks produced during replay,
// - whether any replay progress occurred,
// - an error if replay failed.
func (b *TxnBatchBuilder) replayPending(o replayOpts) ([]*EmittedBlock, bool, error) {
	var out []*EmittedBlock
	progressed := false
	stagnantPasses := 0
	for b.pending.len() > 0 {
		passIncluded := false
		passEmitted := false
		stop := false
		// Drain the currently-ready transactions onto the block. Placing one may
		// promote that sender's next transaction into the queue, which this same
		// pass then picks up; transactions that don't fit are set aside in
		// leftover and re-enqueued after the pass (they may fit once the block
		// emits and a fresh one starts). Per-sender order is automatic: a sender
		// never has more than one transaction in the queue at a time.
		var leftover []pendingEntry
		for {
			entry, ok := b.pending.dequeue()
			if !ok {
				break
			}
			candidate, err := b.observeCandidate(entry, false)
			if err != nil {
				return nil, false, err
			}
			emitted, included, err := b.pushCandidate(candidate, o.retry)
			if err != nil {
				return nil, false, err
			}
			if emitted != nil {
				out = append(out, emitted)
				progressed = true
				passEmitted = true
			}
			if included {
				progressed = true
				passIncluded = true
				b.pending.placed(entry.sender)
				continue
			}
			leftover = append(leftover, entry)
			if o.stopAfterEmit && emitted != nil {
				// One block emitted; leave the rest of pending for a later replay.
				stop = true
				break
			}
		}
		for _, entry := range leftover {
			b.pending.restore(entry)
		}
		if stop {
			break
		}
		if passIncluded {
			stagnantPasses = 0
			continue
		}
		// Allow one extra emission-only pass, so deferred txs can retry against
		// the freshly started block context. If a second full pass still has no
		// inclusions, consider replay stalled.
		if passEmitted {
			stagnantPasses++
			if stagnantPasses < 2 {
				continue
			}
		}
		break
	}
	return out, progressed, nil
}

// drainCurrentAndPending is the end-of-stream (Finish) drain: it seals the
// policy's open block, then alternates full pending replays with force-emits
// until pending is empty, so a replay that stalls against a partial block always
// gets a fresh one to retry against.
//
// In contrast, the normal ProcessTx path replays pending without forcing a
// partial current block emission, the max-age boundary (flushOlderThan)
// force-seals only to make room for a declined stale transaction (or, under
// scopeAll, to retire a stale current block), and the lookahead barrier
// (drainLookaheadBoundary) drains like Finish but keeps the last under-filled
// block open.
func (b *TxnBatchBuilder) drainCurrentAndPending() ([]*EmittedBlock, error) {
	if _, ok := b.policy.(PendingBeforeEmitFiller); ok {
		return b.drainFiller()
	}
	var out []*EmittedBlock
	emitted, err := b.forceEmitCurrentBlock()
	if err != nil {
		return nil, err
	}
	if emitted != nil {
		out = append(out, emitted)
	}
	for {
		drained, drainedProgress, err := b.replayPending(replayOpts{})
		if err != nil {
			return nil, err
		}
		out = append(out, drained...)
		if !drainedProgress {
			// Replay stalled with the current block left open (e.g. the emit-trigger
			// probe defers a candidate that does not fit the partial block instead of
			// sealing it). At end-of-stream we must not strand pending entries:
			// force-emit the current block to open a fresh one and retry — a fresh
			// (widened) block always admits a singleton.
			if b.pending.len() == 0 {
				break
			}
			emitted, err := b.forceEmitCurrentBlock()
			if err != nil {
				return nil, err
			}
			if emitted == nil {
				// Pending is non-empty, replay made no progress, and there is no open
				// current block to flush: the remaining candidate cannot be placed even
				// in a fresh block. Finish is best-effort, so leave it pending rather
				// than spinning. (The oversized-singleton widening makes this path
				// unreachable for size reasons; it remains only as a stall backstop.)
				break
			}
			out = append(out, emitted)
			continue
		}
		emitted, err := b.forceEmitCurrentBlock()
		if err != nil {
			return nil, err
		}
		if emitted != nil {
			out = append(out, emitted)
		}
	}
	return out, nil
}

// drainFiller is the end-of-stream (Finish) drain for a PendingBeforeEmitFiller
// policy. It exhausts the deferred (pending) pool by packing each block exactly
// the way the live stream does — fill it "in a bad way" first, then top off the
// spare capacity — rather than collapsing into a single sequential gas-fit fill.
//
// Each iteration builds and seals one block:
//
//  1. Bad-pack (retry=false): first-pass admission, identical to PushCandidate on
//     the live stream, extends the block's RAW dependency chain with conflicting
//     pending txns and re-defers the RAW-clean ones. The pending pool is not
//     conflict-free — a tx was deferred because it was RAW-clean against the block
//     it was first observed against, but the leftovers can still conflict with one
//     another (and with a freshly-seeded block), so re-running first-pass over them
//     reconstructs those RAW chains instead of dissolving them into parallel work.
//
//  2. Top-off (retry=true): with no more conflicting candidates to admit, fill the
//     block's remaining capacity on a pure gas-fit basis so the deferred RAW-clean
//     txns top it off rather than being stranded or dribbled out as singletons.
//
// Both passes use stopAfterEmit=true, so each is bounded to the current block: when
// a pass overflows and seals a block, the next iteration bad-packs the freshly
// opened one. The loop runs until pending is exhausted, which it always reaches: the
// gas-fit top-off either places a tx or (on a non-empty block) flushes and emits, so
// it never stagnates — a top-off that emits nothing means pending drained fully into
// the still-open block. Every iteration therefore either emits a block (strictly
// shrinking pending) or breaks with pending empty.
//
// replayPending is non-forcing, so once pending is exhausted the final under-filled
// block is left open; Finish force-emits it since no more input will arrive. The
// lookahead barrier runs the same loop (drainFillerPending) and keeps that block
// open.
//
// The max-age boundary uses the same per-block shape, see replayPendingOneBlock.
func (b *TxnBatchBuilder) drainFiller() ([]*EmittedBlock, error) {
	out, err := b.drainFillerPending()
	if err != nil {
		return nil, err
	}
	emitted, err := b.forceEmitCurrentBlock()
	if err != nil {
		return nil, err
	}
	if emitted != nil {
		out = append(out, emitted)
	}
	return out, nil
}

// drainFillerPending is drainFiller's loop: it exhausts pending one block at a
// time (bad-pack, then top-off) and leaves the final under-filled block open.
func (b *TxnBatchBuilder) drainFillerPending() ([]*EmittedBlock, error) {
	var out []*EmittedBlock
	for b.pending.len() > 0 {
		// 1) Fill the current block "in a bad way" (RAW-preferring).
		badPacked, _, err := b.replayPending(replayOpts{stopAfterEmit: true})
		if err != nil {
			return nil, err
		}
		out = append(out, badPacked...)
		if len(badPacked) > 0 {
			// A conflicting tx overflowed and sealed a full block; bad-pack the next.
			continue
		}
		// 2) Sequentially top off the spare capacity of that block from pending.
		toppedOff, _, err := b.replayPending(replayOpts{stopAfterEmit: true, retry: true})
		if err != nil {
			return nil, err
		}
		out = append(out, toppedOff...)
		if len(toppedOff) == 0 {
			// Neither pass sealed a block: pending drained into the still-open current
			// block without overflowing it, so there is nothing left to pack.
			break
		}
	}
	return out, nil
}

// drainLookaheadBoundary is the lookaheadEmission barrier action: the Finish
// drain minus the tail seal. Non-filler policies force-emit the open block, then
// replay pending into fresh blocks (force-emitting each one that fills) until a
// replay pass makes no progress or pending is exhausted; the last under-filled
// block stays open for the next batch. Filler policies top off the open block
// through drainFillerPending and likewise keep the tail open.
func (b *TxnBatchBuilder) drainLookaheadBoundary() ([]*EmittedBlock, error) {
	if _, ok := b.policy.(PendingBeforeEmitFiller); ok {
		return b.drainFillerPending()
	}
	var out []*EmittedBlock
	emitted, err := b.forceEmitCurrentBlock()
	if err != nil {
		return nil, err
	}
	if emitted != nil {
		out = append(out, emitted)
	}
	for {
		drained, drainedProgress, err := b.replayPending(replayOpts{})
		if err != nil {
			return nil, err
		}
		out = append(out, drained...)
		if !drainedProgress || b.pending.len() == 0 {
			// Replay stalled or ran dry: keep the partial block open for the
			// stream. A stalled entry is retried at the next barrier or at Finish.
			break
		}
		emitted, err := b.forceEmitCurrentBlock()
		if err != nil {
			return nil, err
		}
		if emitted != nil {
			out = append(out, emitted)
		}
	}
	return out, nil
}

// forceEmitCurrentBlock asks the policy to emit whatever it currently holds and
// materializes it, returning (nil, nil) when the policy's current block is empty.
//
// Before sealing, the open block is topped off from the filler source
// (fillFromSource). If the policy seals the block during the fill, that block is
// the forced emission: callers only need "the open block is sealed and a fresh
// one is open", which holds whichever branch seals it.
func (b *TxnBatchBuilder) forceEmitCurrentBlock() (*EmittedBlock, error) {
	if filled, err := b.fillFromSource(); err != nil || filled != nil {
		return filled, err
	}
	block, schedule, err := b.policy.ForceEmitCurrent()
	if err != nil {
		return nil, err
	}
	return b.emitPackedBlock(block, schedule, true /*forced*/)
}

// hasStale reports whether any un-emitted transaction in scope originates from
// a batch <= cutoff: pending only for scopePending (EmissionMaxAge); pending or
// the current block's own transactions (currentBlockOldestBatch) for scopeAll
// (EmissionMaxAgeAll). cutoff must be below math.MaxUint64, which both trackers
// use to mean "empty". It must be called with no pending entry outstanding
// (outside replayPending), see pendingQueue.oldestBatch.
//
// Under scopeAll the pending clause is checked in both retry orders, but it is
// only ever decisive under PendingGasDesc. Under PendingFIFO every fresh block
// starts with a pending replay that offers the lowest sequence (oldest batch)
// first, and every policy admits into an empty block, so the open block's oldest
// transaction is never younger than the oldest pending entry and the open-block
// clause fires first. Under PendingGasDesc the first entry offered may be a
// large young one, and an older small entry can then be declined against the
// partly filled block, leaving a stale pending entry behind a young open block.
func (b *TxnBatchBuilder) hasStale(cutoff uint64, scope maxAgeScope) bool {
	if b.pending.oldestBatch() <= cutoff {
		return true
	}
	return scope == scopeAll && b.currentBlockOldestBatch <= cutoff
}

// flushOlderThan guarantees that when it returns, no pending transaction with an
// origin batch <= cutoff remains: every such transaction has been placed into a
// block, emitted or still open. Under scopeAll it additionally guarantees the
// current block holds no transaction that old, force-sealing it if needed.
//
// Each iteration re-offers the pending queue, stale and young entries alike in
// the queue's retry order, until one block is emitted (replayPendingOneBlock),
// so a flushed block may hold transactions from batches later than the cutoff.
// If that sealed a block naturally, the next iteration runs against the fresh
// block. Otherwise, if something stale is still in scope (a stale pending
// transaction was declined and needs a fresh block, or under scopeAll the
// current block holds a stale transaction), the current block is force-sealed
// and the loop continues; else the flush is done and the current block stays
// open for the next batch. Under scopePending a block that received a stale
// transaction is therefore not sealed on that account: force-seals only ever
// make room.
//
// Termination: every non-exiting iteration emits a non-empty block, nothing
// joins the un-emitted set during the flush (fillers join a block only inside
// the force-emit that seals it, and never enter pending), and a stale pending
// transaction is placed no later than its first offer against an empty block.
func (b *TxnBatchBuilder) flushOlderThan(cutoff uint64, scope maxAgeScope) ([]*EmittedBlock, error) {
	var out []*EmittedBlock
	for {
		emitted, err := b.replayPendingOneBlock()
		if err != nil {
			return nil, err
		}
		out = append(out, emitted...)
		if len(emitted) > 0 {
			continue // a natural emission opened a fresh block; replay against it
		}
		if !b.hasStale(cutoff, scope) {
			break
		}
		sealed, err := b.forceEmitCurrentBlock()
		if err != nil {
			return nil, err
		}
		if sealed == nil {
			// Unreachable for the shipped policies: each widens an empty block for
			// an oversized singleton, so a stale transaction always fits a fresh
			// block. Kept as a guard against looping forever if a policy breaks that.
			return nil, fmt.Errorf("stale transaction (batch <= %d) not placeable in an empty block by policy %s", cutoff, b.policy.Name())
		}
		out = append(out, sealed)
	}
	return out, nil
}

// replayPendingOneBlock replays the pending queue into the open block and
// returns as soon as one block is emitted, so every block is packed the way the
// live stream packs it. Non-filler policies get a single first-pass replay.
// PendingBeforeEmitFiller policies get one iteration of drainFiller's per-block
// shape: a bad-pack pass (first-pass admission) and, if that sealed nothing, a
// gas-fit top-off pass through RetryPushCandidate. Stopping at the first
// emission keeps retry=true confined to the block that deferred those
// candidates.
//
// When it emits nothing, every pending entry the policy would admit into the
// open block is in it; the policy declined the rest (if any) for this block, so
// a caller that wants them placed must seal it and re-run this against the
// fresh block.
func (b *TxnBatchBuilder) replayPendingOneBlock() ([]*EmittedBlock, error) {
	out, _, err := b.replayPending(replayOpts{stopAfterEmit: true})
	if err != nil || len(out) > 0 {
		return out, err
	}
	if _, ok := b.policy.(PendingBeforeEmitFiller); ok {
		out, _, err = b.replayPending(replayOpts{stopAfterEmit: true, retry: true})
	}
	return out, err
}

// observeCandidate speculatively executes a transaction to obtain its
// metadata/sender, capturing it on first observation when a capture writer is
// attached. The assembler rebuilds the Candidate on every observation, so the
// builder's own bookkeeping (source index, arrival height) is re-applied from
// the pending entry each time.
func (b *TxnBatchBuilder) observeCandidate(entry pendingEntry, firstObservation bool) (Candidate, error) {
	candidate, err := b.builder.ObserveCandidate(entry.tx, entry.batchID, entry.sequence)
	if err != nil {
		return Candidate{}, err
	}
	candidate.SourceIndex = entry.sourceIndex
	candidate.ArrivalHeight = entry.arrivalHeight
	if firstObservation && b.capture != nil {
		if err := b.capture.ObserveCandidate(candidate); err != nil {
			return Candidate{}, fmt.Errorf("capture candidate %d: %w", entry.sequence, err)
		}
	}
	return candidate, nil
}

// pushCandidate offers an already-observed candidate to the policy and applies
// the result: it materializes an emitted block (and reports the candidate was
// not included), commits an included candidate, or reports a deferral. Per-
// sender ordering is handled by the caller (ProcessTx / replayPending) via
// the pending/blocked structures, so pushCandidate is only ever called on a
// candidate that is allowed to be placed now.
//
// retry selects the policy entry point: fresh stream observations use
// PushCandidate, while re-offers of an already-deferred (pending) candidate, and
// every offer of a filler (fillFromSource), use RetryPushCandidate for policies
// that implement PendingBeforeEmitFiller. retry is only ever true when that
// interface is satisfied (see replayPending and fillFromSource), so the
// assertion below is guaranteed.
func (b *TxnBatchBuilder) pushCandidate(candidate Candidate, retry bool) (*EmittedBlock, bool, error) {
	var result PushResult
	var err error
	if retry {
		result, err = b.policy.(PendingBeforeEmitFiller).RetryPushCandidate(candidate)
	} else {
		result, err = b.policy.PushCandidate(candidate)
	}
	if err != nil {
		return nil, false, err
	}
	if result.EmittedBlock != nil {
		if result.CandidateIncluded {
			return nil, false, fmt.Errorf("policy returned emitted block and included current candidate %s", candidate.Tx.Hash())
		}
		emitted, err := b.emitPackedBlock(result.EmittedBlock, result.EmittedSchedule, false /*natural: policy filled the block*/)
		return emitted, false, err
	}
	if !result.CandidateIncluded {
		return nil, false, nil
	}
	// Reserve the same per-worker headroom the packing policy widens to for an
	// oversized singleton (its execution task plus the validation task at eEnd+1);
	// see the queueGasLimit widening in cross_worker_*_policy.go. Keeping the two
	// in lockstep ensures the schedule's top validation position never exceeds
	// header.GasLimit / NumWorkers, the per-worker limit the policy packs
	// against. (The executor's own per-worker gas limit is the whole
	// header.GasLimit.)
	minSingletonGas := candidate.Tx.Gas() + 1 + validationGasPerTx
	if b.builder.CurrentBlockGasLimit() < minSingletonGas {
		if err := b.builder.SetCurrentBlockGasLimit(minSingletonGas * b.policy.NumWorkers()); err != nil {
			return nil, false, err
		}
	}
	if err := b.builder.CommitCandidate(candidate); err != nil {
		return nil, false, err
	}
	b.currentBlockOldestBatch = min(b.currentBlockOldestBatch, candidate.BatchID)
	b.openBlockHashes[candidate.Tx.Hash()] = struct{}{}
	return nil, true, nil
}

func (b *packedBlockBuilder) beginBlock() error {
	statedb, err := b.sourceChain.StateAt(b.parent.Root())
	if err != nil {
		return fmt.Errorf("open state at parent root %s: %w", b.parent.Root().Hex(), err)
	}
	header, err := makeRepackedHeader(b.config, b.parent, statedb, b.engine, b.chainView)
	if err != nil {
		return err
	}
	if err := core.ApplyUpgrades(b.config, &b.parent.Header().Time, core.NewBlockContext(header.Number, header.Time), statedb); err != nil {
		return fmt.Errorf("apply upgrades for block %d: %w", header.Number.Uint64(), err)
	}
	context := core.NewEVMBlockContext(header, b.chainView, nil)
	b.statedb = statedb
	b.blockState = parallel.NewSequentialBlockState(statedb)
	b.header = header
	b.evm = vm.NewEVM(context, vm.TxContext{}, statedb, b.config, vm.Config{})
	// Split SSTORE and LOG gas as the deterministic executors' worker EVMs do, so that
	// the executor can report how much of a transaction's gas they defer.
	// Consensus gas, and so everything else observed here, is unaffected.
	b.evm.SplitGasCost()
	b.usedGas = 0
	b.txs = nil
	b.receipts = nil
	return nil
}

func makeRepackedHeader(
	config *params.ChainConfig,
	parent *types.Block,
	statedb *state.StateDB,
	engine consensus.Engine,
	chainView consensus.ChainHeaderReader,
) (*types.Header, error) {
	time := parent.Time() + defaultRepackedBlockGapSeconds
	timeMS := customtypes.HeaderTimeMilliseconds(parent.Header()) + defaultRepackedBlockGapSeconds*1000

	extra := params.GetExtra(config)
	gasLimit, err := customheader.GasLimit(extra, parent.Header(), timeMS)
	if err != nil {
		return nil, fmt.Errorf("calculate gas limit: %w", err)
	}
	baseFee, err := customheader.BaseFee(extra, parent.Header(), timeMS)
	if err != nil {
		return nil, fmt.Errorf("calculate base fee: %w", err)
	}

	header := &types.Header{
		Root:       statedb.IntermediateRoot(config.IsEIP158(parent.Number())),
		ParentHash: parent.Hash(),
		Coinbase:   constants.BlackholeAddr,
		Difficulty: engine.CalcDifficulty(chainView, time, parent.Header()),
		GasLimit:   gasLimit,
		Number:     new(big.Int).Add(parent.Number(), common.Big1),
		Time:       time,
		BaseFee:    baseFee,
	}
	if config.IsCancun(header.Number, header.Time) {
		var parentExcessBlobGas uint64
		var parentBlobGasUsed uint64
		if parent.ExcessBlobGas() != nil {
			parentExcessBlobGas = *parent.ExcessBlobGas()
			parentBlobGasUsed = *parent.BlobGasUsed()
		}
		excessBlobGas := eip4844.CalcExcessBlobGas(parentExcessBlobGas, parentBlobGasUsed)
		header.ExcessBlobGas = &excessBlobGas
		header.BlobGasUsed = new(uint64)
		header.ParentBeaconRoot = new(common.Hash)
	}
	if extra.IsGranite(header.Time) {
		headerExtra := customtypes.GetHeaderExtra(header)
		headerExtra.TimeMilliseconds = &timeMS
	}
	return header, nil
}

func cloneReceipt(receipt *types.Receipt) *types.Receipt {
	if receipt == nil {
		return nil
	}
	cloned := *receipt
	if receipt.BlockNumber != nil {
		cloned.BlockNumber = new(big.Int).Set(receipt.BlockNumber)
	}
	if receipt.EffectiveGasPrice != nil {
		cloned.EffectiveGasPrice = new(big.Int).Set(receipt.EffectiveGasPrice)
	}
	if receipt.BlobGasPrice != nil {
		cloned.BlobGasPrice = new(big.Int).Set(receipt.BlobGasPrice)
	}
	if len(receipt.Logs) > 0 {
		cloned.Logs = make([]*types.Log, len(receipt.Logs))
		for i, log := range receipt.Logs {
			if log == nil {
				continue
			}
			logCopy := *log
			if len(log.Topics) > 0 {
				logCopy.Topics = append([]common.Hash(nil), log.Topics...)
			}
			if len(log.Data) > 0 {
				logCopy.Data = append([]byte(nil), log.Data...)
			}
			cloned.Logs[i] = &logCopy
		}
	}
	return &cloned
}

type repackedChainView struct {
	base     *core.BlockChain
	config   *params.ChainConfig
	engine   consensus.Engine
	current  *types.Block
	headers  map[common.Hash]*types.Header
	blocks   map[common.Hash]*types.Block
	byNumber map[uint64]*types.Block
}

func newRepackedChainView(base *core.BlockChain, config *params.ChainConfig, parent *types.Block, engine consensus.Engine) *repackedChainView {
	view := &repackedChainView{
		base:    base,
		config:  config,
		engine:  engine,
		current: parent,
		headers: make(map[common.Hash]*types.Header),
		blocks:  make(map[common.Hash]*types.Block),
		byNumber: map[uint64]*types.Block{
			parent.NumberU64(): parent,
		},
	}
	view.headers[parent.Hash()] = parent.Header()
	view.blocks[parent.Hash()] = parent
	return view
}

// repackedChainViewRetained bounds how many recently-emitted blocks the
// in-memory overlay keeps. The deepest backward reach of any consumer is the
// EVM BLOCKHASH opcode (core.GetHashFn), which the EVM caps at 256 ancestors;
// the extra headroom is slack. Any lookup that falls outside the window misses
// the maps and falls through to v.base (the real source chain, which has every
// emitted block via WriteBlockAndSetHead), so pruning is loss-free.
const repackedChainViewRetained = 512

func (v *repackedChainView) AddBlock(block *types.Block) {
	if block == nil {
		return
	}
	v.current = block
	v.headers[block.Hash()] = block.Header()
	v.blocks[block.Hash()] = block
	v.byNumber[block.NumberU64()] = block
	v.pruneBelow(block.NumberU64())
}

// pruneBelow drops overlay entries for blocks older than the retention window.
// It walks downward from the cutoff until it hits a number that is no longer
// present, so each emitted block is deleted exactly once and the call is
// amortised O(1).
func (v *repackedChainView) pruneBelow(current uint64) {
	if current < repackedChainViewRetained {
		return
	}
	for n := current - repackedChainViewRetained; ; n-- {
		old, ok := v.byNumber[n]
		if !ok {
			break
		}
		delete(v.byNumber, n)
		delete(v.headers, old.Hash())
		delete(v.blocks, old.Hash())
		if n == 0 {
			break
		}
	}
}

func (v *repackedChainView) Config() *params.ChainConfig { return v.config }
func (v *repackedChainView) Engine() consensus.Engine    { return v.engine }

func (v *repackedChainView) CurrentHeader() *types.Header {
	if v.current != nil {
		return v.current.Header()
	}
	return v.base.CurrentHeader()
}

func (v *repackedChainView) GetHeader(hash common.Hash, number uint64) *types.Header {
	if block, ok := v.byNumber[number]; ok && block.Hash() == hash {
		return block.Header()
	}
	if header, ok := v.headers[hash]; ok && header.Number.Uint64() == number {
		return header
	}
	return v.base.GetHeader(hash, number)
}

func (v *repackedChainView) GetHeaderByNumber(number uint64) *types.Header {
	if block, ok := v.byNumber[number]; ok {
		return block.Header()
	}
	return v.base.GetHeaderByNumber(number)
}

func (v *repackedChainView) GetHeaderByHash(hash common.Hash) *types.Header {
	if header, ok := v.headers[hash]; ok {
		return header
	}
	return v.base.GetHeaderByHash(hash)
}

func (v *repackedChainView) GetBlock(hash common.Hash, number uint64) *types.Block {
	if block, ok := v.byNumber[number]; ok && block.Hash() == hash {
		return block
	}
	if block, ok := v.blocks[hash]; ok && block.NumberU64() == number {
		return block
	}
	return v.base.GetBlock(hash, number)
}
