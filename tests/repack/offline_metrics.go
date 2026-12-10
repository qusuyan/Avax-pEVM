package repack

import (
	"sort"
	"strconv"

	"github.com/ava-labs/libevm/common"
)

// offlineKeyString formats a hashed access key the same way newOfflineCandidate
// (accessSetFromHashes) does, so exclusion sets match the candidates' keys.
func offlineKeyString(h uint64) string { return strconv.FormatUint(h, 16) }

// offline_metrics.go adds a metrics-rich offline replay used by the IBP / packing
// design-space exploration (tests/repack/ibp_explore). It mirrors
// ReplayCaptureWithOptions exactly (same production builder, same per-source-block
// loop) but collects per-emitted-block diagnostics — inherent parallelism (IBP),
// achieved parallel speedup from the schedule's per-worker spans, and fill — so a
// what-if sweep can separate grouping quality from scheduling quality without
// touching the existing harness.

// BlockMetric is one emitted block's diagnostics under offline replay.
type BlockMetric struct {
	Index           int
	Height          uint64
	TxCount         int
	LongestChain    int
	LongestGasChain uint64
	// IBP = TxCount / LongestChain: inherent (placement-independent) parallelism of
	// the txn set grouped into this block. Upper bound on achievable speedup.
	IBP float64
	// IBPGas = ExecGas / LongestGasChain: the gas-weighted inherent speedup bound
	// (the physically meaningful one — work is gas, not tx count).
	IBPGas   float64
	ExecGas  uint64 // sum of scheduler gas (EffectiveGas) over the block's txs = parallel "work"
	GasUsed  uint64 // realized receipt gas (utilization numerator)
	Capacity uint64 // GasLimit * Workers (per-block capacity)
	Util     float64
	Makespan uint64 // max over workers of QueueGasUsed (the schedule's critical span)
	WorkSum  uint64 // sum over workers of QueueGasUsed (per-worker spans incl. idle gaps)
	// ClockGas is the part of ExecGas that advances the workers' clocks, and
	// DeferredGas the part that the deterministic executors defer and charge
	// against the workers' gas limits instead. Makespan and WorkSum are
	// positions on those clocks, so they compare with ClockGas, not ExecGas.
	ClockGas    uint64
	DeferredGas uint64
	// GasLimitSpan is the most any worker uses of its gas limit: the max over
	// workers of QueueGasUsed + QueueDeferredGas. Without deferred gas it
	// equals Makespan.
	GasLimitSpan uint64
	Workers      int    // worker count (for fill/balance decomposition)
	GasLimit     uint64 // per-worker gas limit (Capacity/Workers)
	// Speedup = ClockGas / Makespan: achieved parallel speedup of THIS schedule
	// (load balance across workers). 1.0 for a single-worker schedule. With
	// nothing deferred, the gap between Speedup and min(IBPGas, Workers) is
	// scheduling loss. With deferred gas the two are in different units —
	// IBPGas weighs a dependency chain by all of its gas, Speedup by the gas
	// on the workers' clocks — and Speedup can exceed IBPGas.
	Speedup float64
	// Forced is true when the builder force-sealed this block at a max-age boundary
	// or at Finish, false when the policy sealed it naturally on fill.
	Forced bool
	// --- execution-vs-commit order analysis ---
	// VMonotone is true when block.Txs is in non-decreasing validation (commit)
	// packed order — i.e. the block is ordered by commit order (txIndex == commit
	// order), which the deterministic executor's validation chain relies on. Should
	// always be true (SortByValidatePosition); false flags a packing bug.
	VMonotone bool
	// ExecCommitInversions is the number of tx pairs (i<j in commit order) whose
	// EXECUTION order under the packed (gas, workerID) total order is reversed
	// (i executes after j). These are the "executed in the opposite order of
	// commit" cases — a tx that commits earlier but executes later, the shape that
	// risks a stale read and re-execution when the pair is RAW-dependent.
	ExecCommitInversions int
	// AdjExecCommitInversions is the same restricted to adjacent commit-order pairs
	// (i, i+1): how often the next-to-commit tx actually executes first.
	AdjExecCommitInversions int
}

// ReplayCaptureBlockMetrics runs the given policy over a captured stream and
// returns per-emitted-block metrics plus the aggregate summary. The control flow
// is the production TxnBatchBuilder, identical to ReplayCaptureWithOptions.
//
// dropWriteOnlyMinFrac models commutative balance deltas: when > 0, any access
// key that is WRITTEN by at least that fraction of txs and READ by none is
// removed from every candidate's read/write set before replay. A write-only key
// carries no real dependency once its writes are commutative deltas (no reader =
// no RAW/WAR; delta-vs-delta WAW commutes), so dropping it lets the policy skip
// the spurious conflict. Use ~0.99 to drop just the universal coinbase reward
// key, or a tiny epsilon to drop every write-only key.
func ReplayCaptureBlockMetrics(events []CaptureEvent, policy Policy, constraints Constraints, startHeight uint64, opts ReplayOptions, dropWriteOnlyMinFrac float64, foldCommutative bool) ([]BlockMetric, Summary, error) {
	excluded := commutativeWriteOnlyKeys(events, dropWriteOnlyMinFrac)
	candidates := make(map[common.Hash]*offlineCandidate)
	for i := range events {
		if rec := events[i].Candidate; rec != nil {
			oc := newOfflineCandidate(rec)
			if len(excluded) > 0 {
				dropKeys(oc.read, excluded)
				dropKeys(oc.write, excluded)
			}
			// foldCommutative reproduces the pre-fix behavior on a delta-tagged
			// capture: treat commutative balance deltas as ordinary (conflicting)
			// writes by merging them into the write set.
			if foldCommutative {
				oc.write.AddAll(oc.comm)
				oc.comm = nil
			}
			candidates[oc.tx.Hash()] = oc
		}
	}

	assembler := newOfflineAssembler(candidates, startHeight)
	builder := NewTxnBatchBuilder(policy, assembler, constraints.LookaheadBatches)
	builder.SetPendingOrder(opts.PendingOrder)
	if err := builder.SetEmissionMode(opts.Emission); err != nil {
		return nil, Summary{}, err
	}
	summaryBuilder := NewSummaryBuilder(policy.Name(), constraints)

	var metrics []BlockMetric
	observe := func(emitted []*EmittedBlock) {
		for _, eb := range emitted {
			_ = summaryBuilder.ObserveEmittedBlock(*eb.Packed, eb.Block, eb.Forced)
			metrics = append(metrics, blockMetric(len(metrics), eb, constraints))
		}
	}

	firstBatch := true
	var curBatchHeight uint64
	for i := range events {
		ev := events[i]
		if ev.Batch != nil {
			if !firstBatch {
				emitted, err := builder.EndTxnBatch(curBatchHeight)
				if err != nil {
					return nil, Summary{}, err
				}
				observe(emitted)
			}
			firstBatch = false
			curBatchHeight = ev.Batch.Height
			summaryBuilder.ObserveSourceBlock(ev.Batch.SourceTxs, ev.Batch.SourceGas)
			continue
		}
		rec := ev.Candidate
		oc := candidates[offlineCandidateKey(rec)]
		emitted, err := builder.ProcessTx(oc.tx, rec.BatchID, rec.Index)
		if err != nil {
			return nil, Summary{}, err
		}
		observe(emitted)
	}
	if !firstBatch {
		emitted, err := builder.EndTxnBatch(curBatchHeight)
		if err != nil {
			return nil, Summary{}, err
		}
		observe(emitted)
	}
	emitted, err := builder.Finish()
	if err != nil {
		return nil, Summary{}, err
	}
	observe(emitted)

	return metrics, summaryBuilder.Summary(), nil
}

// commutativeWriteOnlyKeys returns the offline access-set keys (the hashed-key
// string form used by newOfflineCandidate) that are written by >= minFrac of txs
// and never read — the coinbase reward path and other pure delta sinks. Returns
// nil when minFrac <= 0.
func commutativeWriteOnlyKeys(events []CaptureEvent, minFrac float64) AccessSet {
	if minFrac <= 0 {
		return nil
	}
	wFreq := make(map[uint64]int)
	rSeen := make(map[uint64]bool)
	nTx := 0
	for i := range events {
		rec := events[i].Candidate
		if rec == nil {
			continue
		}
		nTx++
		for _, k := range rec.WriteKeys {
			wFreq[k]++
		}
		for _, k := range rec.ReadKeys {
			rSeen[k] = true
		}
	}
	out := make(AccessSet)
	for k, wn := range wFreq {
		if !rSeen[k] && float64(wn) >= minFrac*float64(nTx) {
			out[offlineKeyString(k)] = struct{}{}
		}
	}
	return out
}

func dropKeys(set AccessSet, drop AccessSet) {
	for k := range drop {
		delete(set, k)
	}
}

func blockMetric(index int, eb *EmittedBlock, constraints Constraints) BlockMetric {
	packed := eb.Packed
	var execGas, clockGas uint64
	for _, pt := range packed.Txs {
		execGas += pt.Candidate.Metadata.EffectiveGas(pt.Candidate.Tx.Gas())
		clockGas += pt.Candidate.Metadata.ClockGas(pt.Candidate.Tx.Gas())
	}
	var makespan, workSum, gasLimitSpan uint64
	for w, g := range packed.QueueGasUsed {
		workSum += g
		if g > makespan {
			makespan = g
		}
		if w < len(packed.QueueDeferredGas) {
			g += packed.QueueDeferredGas[w]
		}
		if g > gasLimitSpan {
			gasLimitSpan = g
		}
	}
	m := BlockMetric{
		Index:           index,
		Height:          packed.Height,
		TxCount:         len(packed.Txs),
		LongestChain:    packed.LongestChain,
		LongestGasChain: packed.LongestGasChain,
		ExecGas:         execGas,
		ClockGas:        clockGas,
		DeferredGas:     execGas - clockGas,
		GasLimitSpan:    gasLimitSpan,
		Makespan:        makespan,
		WorkSum:         workSum,
		Workers:         int(constraints.Workers),
		GasLimit:        packed.GasLimit,
		Capacity:        packed.GasLimit * constraints.Workers,
		Forced:          eb.Forced,
	}
	if packed.LongestChain > 0 {
		m.IBP = float64(len(packed.Txs)) / float64(packed.LongestChain)
	}
	if packed.LongestGasChain > 0 {
		m.IBPGas = float64(execGas) / float64(packed.LongestGasChain)
	}
	if eb.Block != nil {
		m.GasUsed = eb.Block.GasUsed()
	}
	if m.Capacity > 0 {
		m.Util = float64(m.GasUsed) / float64(m.Capacity)
	}
	// Achieved schedule speedup. A single-worker schedule (sequential_fill,
	// very_bad) leaves QueueGasUsed empty/zero, so makespan is 0 — by definition
	// no parallelism, speedup 1.
	// Both sides are clock gas: the work as the clock counts it over how far
	// the busiest worker's clock runs.
	if makespan > 0 {
		m.Speedup = float64(clockGas) / float64(makespan)
	} else {
		m.Speedup = 1
	}
	m.VMonotone, m.ExecCommitInversions, m.AdjExecCommitInversions = orderStats(packed.Txs)
	return m
}

// orderStats analyses a block whose Txs are in commit (validation) order. It
// returns whether that order is actually monotone in validation packed position
// (a sanity check on SortByValidatePosition), plus the number of total and
// adjacent inversions between EXECUTION packed order and commit order — the
// "executed before a tx that commits earlier" cases that the deterministic
// executor's optimistic validation turns into re-executions when the inverted
// pair is RAW-dependent.
func orderStats(txs []PackedTx) (vMonotone bool, inversions, adjInversions int) {
	n := len(txs)
	vMonotone = true
	if n < 2 {
		return vMonotone, 0, 0
	}
	// Commit order is the slice order; verify V positions are non-decreasing.
	for i := 1; i < n; i++ {
		if packedAfter(txs[i-1].Validate, txs[i].Validate) {
			vMonotone = false
			break
		}
	}
	// execRank[commitIdx] = rank of the tx in EXECUTION packed order.
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(a, b int) bool {
		return packedAfter(txs[order[b]].Execute, txs[order[a]].Execute)
	})
	execRank := make([]int, n)
	for r, commitIdx := range order {
		execRank[commitIdx] = r
	}
	for i := 0; i < n; i++ {
		if i+1 < n && execRank[i] > execRank[i+1] {
			adjInversions++
		}
		for j := i + 1; j < n; j++ {
			if execRank[i] > execRank[j] {
				inversions++
			}
		}
	}
	return vMonotone, inversions, adjInversions
}

// packedAfter reports whether placement a is strictly after b under the executor's
// packed (gas, workerID) total order.
func packedAfter(a, b Placement) bool {
	if a.StartGas != b.StartGas {
		return a.StartGas > b.StartGas
	}
	return a.WorkerID > b.WorkerID
}
