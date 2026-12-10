package repack

import (
	"sort"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
)

// AccessSet is an abstract access-set keyspace used by the offline packer.
// Callers are free to encode keys however they want as long as identical keys
// represent the same logical state object.
type AccessSet map[string]struct{}

func (s AccessSet) Clone() AccessSet {
	if len(s) == 0 {
		return nil
	}
	out := make(AccessSet, len(s))
	for k := range s {
		out[k] = struct{}{}
	}
	return out
}

func (s AccessSet) AddAll(other AccessSet) {
	for k := range other {
		s[k] = struct{}{}
	}
}

func Overlaps(a, b AccessSet) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	if len(a) > len(b) {
		a, b = b, a
	}
	for k := range a {
		if _, ok := b[k]; ok {
			return true
		}
	}
	return false
}

// TxMetadata is the speculative metadata the custom packer needs.
type TxMetadata struct {
	// GasUsed is the gas the transaction counts for against a gas limit: the
	// receipt's gas used, plus the worst-case EIP-150 call stipend inflation
	// (see Executor.ObserveCandidate). It is how far the transaction advances
	// the gas clock of an executor that counts every opcode in full.
	GasUsed uint64
	// DeferredGas is the part of GasUsed that does not advance a worker's gas
	// clock in the deterministic executors: the SSTORE and LOG gas they defer
	// and charge against the worker's gas limit instead (see
	// doc/deferred_sstore_worker_gas_design.md). A schedule-emitting policy
	// gives the transaction's execution task ClockGas of room on the worker's
	// clock and reserves DeferredGas against the worker's limit. It is never
	// more than GasUsed, and zero for a candidate that was not produced by
	// executing the transaction with deferral measured.
	DeferredGas uint64
	ReadSet     AccessSet
	// WriteSet holds the NON-commutative writes (absolute balance sets, nonce,
	// code, storage, lifecycle) — the ones whose order matters.
	WriteSet AccessSet
	// CommWriteSet holds commutative balance-delta writes (the reward/transfer
	// increment path). Two txs that only delta-write the same balance do NOT
	// WAW-conflict, because the MVCC store accumulates deltas commutatively
	// (mergeBalanceWrites / resolveBalanceWrite). They still create a RAW edge for
	// a later READER of that balance, and conflict with absolute sets and reads.
	// Conflict-aware policies gate on this set asymmetrically; order-preserving
	// single-lane policies ignore it. The dominant member is the coinbase reward
	// key, written by ~100% of txs and read by ~none, whose spurious WAW otherwise
	// serializes every block's commit order.
	CommWriteSet AccessSet
	// ExecNanos is the wall time to execute this transaction once in isolation
	// during metadata capture (Executor.ObserveCandidate). It is an executor-
	// independent per-tx cost used to weight the time-weighted longest chain. 0
	// when the candidate was not produced by executing the tx (e.g. offline replay).
	ExecNanos int64
}

// EffectiveGas returns the gas the transaction counts for against a gas
// limit: GasUsed, or the fallback (the transaction's gas limit) when the
// candidate carries no gas metadata.
func (m TxMetadata) EffectiveGas(fallback uint64) uint64 {
	if m.GasUsed != 0 {
		return m.GasUsed
	}
	return fallback
}

// EffectiveDeferredGas returns the part of EffectiveGas that does not advance
// a worker's gas clock in the deterministic executors: DeferredGas, or nothing
// when the candidate carries no gas metadata.
//
// It is always less than the gas used, so that ClockGas is not zero for a
// transaction that uses gas: an execution always advances its worker's clock
// (by the intrinsic gas at least), and the policies place execution tasks as
// non-empty intervals.
func (m TxMetadata) EffectiveDeferredGas() uint64 {
	if m.GasUsed == 0 {
		return 0
	}
	return min(m.DeferredGas, m.GasUsed-1)
}

// ClockGas returns how far the transaction's execution advances a worker's gas
// clock in the deterministic executors: EffectiveGas less what is deferred.
// ClockGas and EffectiveDeferredGas always add up to EffectiveGas.
func (m TxMetadata) ClockGas(fallback uint64) uint64 {
	return m.EffectiveGas(fallback) - m.EffectiveDeferredGas()
}

// Candidate is a transaction in the repacking stream.
type Candidate struct {
	Tx       *types.Transaction
	Metadata TxMetadata
	// BatchID is the source batch (block) the transaction came from and
	// SourceIndex its position in it, both given to TxnBatchBuilder.ProcessTx.
	// Sequence is assigned by the builder: a counter over all transactions fed,
	// so it orders stream transactions by (BatchID, SourceIndex) as one number.
	// It is the transaction's id in the speculative block state, the pending
	// FIFO key, the sort tie-break and the capture key. Fillers draw from the
	// same counter on their first offer, so stream sequences may have gaps and a
	// filler's sequence says nothing about stream order.
	BatchID  uint64
	Sequence uint64
	// Sender is the recovered transaction sender. Policies that reorder the
	// stream (e.g. the emit-trigger probe under a relaxed semantics constraint)
	// must keep each sender's transactions in source (nonce) order, so they need
	// the sender identity. Populated by the executor when observing a candidate.
	Sender common.Address
	// SourceIndex is the transaction's position within its source block (see
	// BatchID). ArrivalHeight is the height of the candidate block that was
	// under construction when the builder first observed the transaction; a
	// deferred transaction lands in a later block, and the tx log (TxLogRecord)
	// reports both so the deferral distance is visible. Both are set by
	// TxnBatchBuilder on every observation, so they are stable for the
	// transaction's lifetime.
	SourceIndex   int
	ArrivalHeight uint64
	// filler is set by the builder when it observes a filler
	// (TxnBatchBuilder.observeFiller); read it through IsFiller.
	filler  bool
	txState parallel.TxnState
	receipt *types.Receipt
}

// IsFiller reports whether the candidate is a filler placed from the builder's
// filler source (TxnBatchBuilder.SetFillerSource) rather than fed from the
// stream. The builder marks it when it observes the filler. A filler has no
// source block: its BatchID is the fillerBatchID sentinel and its SourceIndex
// and ArrivalHeight are zero. Fillers are counted separately in the summary and
// ibp.csv and are left out of the tx log.
func (c Candidate) IsFiller() bool {
	return c.filler
}

// Placement records queue-local timing assigned by a policy.
type Placement struct {
	WorkerID int
	StartGas uint64
	EndGas   uint64
}

// PackedTx is a transaction after a policy has assigned it a queue-local slot.
// Execute is the placement of the transaction's execution task. Validate is
// the placement of its validation task; policies that do not emit a schedule
// leave it zero-valued.
type PackedTx struct {
	Candidate Candidate
	Execute   Placement
	Validate  Placement
}

// PackedBlock is an emitted block candidate from a packing policy.
type PackedBlock struct {
	Height   uint64
	GasLimit uint64
	Txs      []PackedTx
	// QueueGasUsed is, per worker, how far the schedule takes the worker's gas
	// clock. For CrossWorkerTunablePolicy that is the end of the worker's last
	// task. ConflictAwarePolicy reports its watermark, one gas past the end of
	// the worker's last validation task, so on an exact fit QueueGasUsed plus
	// QueueDeferredGas is one gas over the gas limit.
	QueueGasUsed []uint64
	// QueueDeferredGas is, per worker, the gas that the execution tasks
	// scheduled on it defer. It counts against the worker's gas limit on top of
	// QueueGasUsed. Nil for a policy that does not track it.
	QueueDeferredGas []uint64
	// LongestChain is the block's longest RAW (read-after-write) dependency chain,
	// computed incrementally by the packing policy as it places transactions
	// (cross-worker reuses its priorWriteV bookkeeping; sequential_fill its
	// lastWriterDepth map) rather than in a post-hoc pass. 0 means not computed
	// (e.g. policies/harnesses that do not track it).
	LongestChain int
	// LongestGasChain / LongestTimeChain are the same RAW critical path weighted by
	// per-tx scheduler gas (Metadata.EffectiveGas) and per-tx execution time
	// (Metadata.ExecNanos): the maximum, over all dependency chains, of the summed
	// weight along the chain. Because the weights differ, the maximizing chain
	// differs from LongestChain and from each other. Computed by the policy in the
	// same pass as LongestChain; 0 when not computed.
	LongestGasChain  uint64
	LongestTimeChain int64
}

// Transactions returns the ordered transaction list for replay or chain building.
func (b PackedBlock) Transactions() []*types.Transaction {
	out := make([]*types.Transaction, 0, len(b.Txs))
	for _, tx := range b.Txs {
		out = append(out, tx.Candidate.Tx)
	}
	return out
}

// IntraBlockParallelism (IBP) is the block's transaction count divided by its
// longest RAW dependency chain (PackedBlock.LongestChain): 1.0 for a fully serial
// block, up to the tx count for a fully independent block. Returns 0 for an empty
// block or one whose chain was not computed.
func (b PackedBlock) IntraBlockParallelism() float64 {
	if len(b.Txs) == 0 || b.LongestChain <= 0 {
		return 0
	}
	return float64(len(b.Txs)) / float64(b.LongestChain)
}

// PaddingGas returns how much of the workers' gas limits the block leaves
// unused: per worker, the limit less where its clock ends and less the gas
// deferred on it.
func (b PackedBlock) PaddingGas(queueGasLimit uint64) uint64 {
	if queueGasLimit == 0 || len(b.QueueGasUsed) == 0 {
		return 0
	}
	var padding uint64
	for w, gasUsed := range b.QueueGasUsed {
		if w < len(b.QueueDeferredGas) {
			gasUsed += b.QueueDeferredGas[w]
		}
		if gasUsed < queueGasLimit {
			padding += queueGasLimit - gasUsed
		}
	}
	return padding
}

// SortByStartGas orders block transactions by execution start-gas, then worker ID, then sequence.
func (b *PackedBlock) SortByStartGas() {
	sort.Slice(b.Txs, func(i, j int) bool {
		left := b.Txs[i]
		right := b.Txs[j]
		switch {
		case left.Execute.StartGas != right.Execute.StartGas:
			return left.Execute.StartGas < right.Execute.StartGas
		case left.Execute.WorkerID != right.Execute.WorkerID:
			return left.Execute.WorkerID < right.Execute.WorkerID
		default:
			return left.Candidate.Sequence < right.Candidate.Sequence
		}
	})
}

// SortByValidatePosition orders block transactions by their validation start
// position under the packed (gas, workerID) total order — the same total order
// the deterministic executor uses for commit-version comparisons. Ties on raw
// gas are broken by worker ID, then sequence as a deterministic last resort.
//
// Uses SliceStable so that if a future invariant break ever produced two txs
// at the exact same (StartGas, WorkerID, Sequence) triple, the result would
// still be deterministic. Today the placement algorithm guarantees unique
// sequences within a block, so SliceStable is purely defensive.
func (b *PackedBlock) SortByValidatePosition() {
	sort.SliceStable(b.Txs, func(i, j int) bool {
		left := b.Txs[i]
		right := b.Txs[j]
		switch {
		case left.Validate.StartGas != right.Validate.StartGas:
			return left.Validate.StartGas < right.Validate.StartGas
		case left.Validate.WorkerID != right.Validate.WorkerID:
			return left.Validate.WorkerID < right.Validate.WorkerID
		default:
			return left.Candidate.Sequence < right.Candidate.Sequence
		}
	})
}

// Constraints controls the offline packing policies.
type Constraints struct {
	Workers  uint64
	GasLimit uint64
	// LookaheadBatches is the maximum number of source blocks a deferred
	// transaction may wait in pending before the builder seals it into a block
	// (see maxAgeEmission; -emission maxage-all ages the open block too). The
	// name predates per-transaction aging and is kept for flag and script
	// compatibility.
	LookaheadBatches uint
}
