package repack

import (
	"fmt"
	"math"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/libevm/common"
)

// CrossWorkerTunablePolicy is the single cross-worker packing policy, exposing
// the placement knobs catalogued in `doc/done/utilization_investigation.md` via
// CrossWorkerTunableConfig. Its baseline configuration (ExecMinGap + ValMinGap,
// no deferral) is the original interval-based cross-worker placement — registered
// as "cw_baseline"; other configurations toggle one knob at a time so each lever
// can be measured in isolation. (The standalone
// CrossWorkerConflictPolicy this generalized was removed once it became an exact
// special case; the interval primitives live in cross_worker_tunable_helpers.go.)
//
// The dominant finding the investigation surfaced: the baseline scatters
// validation tasks across workers at the gas positions dictated by each E's
// end, which fragments whichever low-ID worker absorbs them and caps
// utilization near 50% even on a conflict-free stream. The ValSameWorker /
// ValSameWorkerPreferred knobs keep each tx's V local to its E worker, which
// removes that fragmentation.

// ExecStrategy selects which worker hosts a candidate's execution task (Knob A).
type ExecStrategy int

const (
	// ExecMinGap ranks workers by (gap, startGas, workerID) — the baseline.
	ExecMinGap ExecStrategy = iota
	// ExecBestFit consolidates: among workers that fit, prefer the one whose
	// placement starts highest (tightest fit), leaving emptier workers free for
	// future large candidates. Ranked by (gap, -startGas, workerID).
	ExecBestFit
	// ExecWorstFit spreads: prefer the worker that ends emptiest after
	// placement. Ranked by (gap, maxEndAfter asc, workerID).
	ExecWorstFit
	// ExecLeastLoaded makes load balance the PRIMARY key: prefer the worker with
	// the lowest current maxEnd, then smallest gap, then workerID. Spreads work
	// across workers aggressively (the literal reading of "don't pile onto one
	// worker"). Trades idle: a conflicting candidate forced onto an empty worker
	// idles from 0 up to its execFloor.
	ExecLeastLoaded
	// ExecMinGapLoadTie keeps min-gap backfill PRIMARY (so sub-floor gaps are still
	// reclaimed) but breaks gap ties by least-loaded worker instead of lowest
	// startGas/workerID. Intended to spread independent work while keeping the
	// idle-minimizing backfill behavior for conflicting work.
	ExecMinGapLoadTie
	// ExecLazyOpen keeps a reserve of untouched lanes: it places on an
	// already-opened (non-empty) lane whenever one fits, choosing the lowest
	// feasible start gas, and only "opens" the next empty lane (lowest workerID)
	// when no opened lane can host the candidate. Still-empty lanes therefore
	// stay available as dedicated homes for large-reservation singletons instead
	// of being nibbled by small round-robin fills — the premature-seal
	// investigation's lazy-lane-opening proposal. Ranked by
	// (emptyFlag, startGas, gap, workerID): among lanes that offer the same
	// start, the one where the placement opens the smallest gap. With
	// AllowStranding the gap is left out of the ranking, as it was before the
	// stranded-gap guard.
	ExecLazyOpen
)

// ValStrategy selects which worker hosts a candidate's validation task (Knob B).
type ValStrategy int

const (
	// ValMinGap ranks all workers by (gap, startGas, workerID) — the baseline.
	ValMinGap ValStrategy = iota
	// ValSameWorker forces V onto E's worker; if V cannot fit there the
	// candidate is treated as not-fitting (B1, strict).
	ValSameWorker
	// ValSameWorkerPreferred tries E's worker first and only falls back to the
	// baseline cross-worker search when V does not fit locally. This keeps the
	// common case fragmentation-free while still letting the topmost E on a
	// worker validate elsewhere instead of forcing a premature emit.
	ValSameWorkerPreferred
	// ValEarliest places V at the globally lowest feasible start gas across all
	// workers (ties broken by workerID). The commit version of a transaction is
	// its V.startGas; a writer that lands a low V raises the conflict floor of
	// every later WAR/WAW dependent by less, so this minimizes the downstream
	// idle a hot writer imposes. Costs the fragmentation the findings doc warned
	// about, so it is mainly interesting for write-heavy / hot-key streams.
	ValEarliest
	// ValLocalElseEarliest prefers E's worker (no fragmentation) and falls back to
	// the globally-earliest V (not the min-gap V) when local does not fit. This is
	// the design-choice-1 heuristic: keep V local in the common case, but when it
	// must go cross-worker, place it as early as possible to minimize the floor it
	// imposes on later conflicting transactions rather than wherever the gap is
	// smallest.
	ValLocalElseEarliest
)

// ProbeTaintMode controls how the emit-trigger probe preserves correctness when
// it defers a no-fit candidate to keep the block open.
type ProbeTaintMode int

const (
	// ProbeTaintConflict (default) preserves full sequential semantics: once a
	// candidate is deferred, every later candidate that conflicts with it (any
	// shared read/write key) also defers. Correct against the original chain's
	// receipts/state, but cascades on hot contracts.
	ProbeTaintConflict ProbeTaintMode = iota
	// ProbeTaintSender preserves only per-sender (nonce) order: once a
	// candidate is deferred, only later candidates *from the same sender* defer.
	// Cross-sender state conflicts are allowed to be reordered, so the repacked
	// chain may diverge from the original execution — valid only when that
	// divergence is acceptable (the chain stays internally consistent and each
	// sender's transactions keep nonce order). Far less cascade than Conflict.
	ProbeTaintSender
)

// CrossWorkerTunableConfig is a named knob configuration.
type CrossWorkerTunableConfig struct {
	PolicyName string
	Exec       ExecStrategy
	Val        ValStrategy

	// GapDeferFrac (Knob C1): if the chosen exec placement would idle more than
	// this fraction of the worker's remaining range above prevEnd, defer the
	// candidate to a later block instead of admitting it. 0 disables.
	GapDeferFrac float64

	// DeferOversizedSingleton (Knob C2b): when tx.Gas() exceeds the per-worker
	// limit and the current block is non-empty, defer the oversized tx so it
	// lands in its own dedicated block instead of widening (and thereby
	// inflating the capacity denominator of) the current block.
	DeferOversizedSingleton bool

	// ProbeTaint selects which later candidates must also defer once the
	// emit-trigger probe (MarkFullProbeGas) has deferred a candidate to keep the
	// block open. See ProbeTaintMode.
	ProbeTaint ProbeTaintMode

	// MarkFullProbeGas changes the emit trigger. A worker is normally marked
	// "full" (and the block emitted once all workers are full) when it cannot
	// host the *current* candidate's worst-case reservation anywhere. A large
	// candidate therefore emits the block even though smaller reusable gaps
	// remain, wasting them. When MarkFullProbeGas > 0, a worker is marked full
	// only when it cannot host a reservation of this (small) size — so a large
	// candidate that does not fit is deferred (re-tried in a later block)
	// instead of sealing the current one, and the block keeps filling with
	// smaller stream candidates until even a probe-sized reservation no longer
	// fits anywhere. This trades a little large-tx latency for much denser
	// blocks. Set to roughly the minimum transaction gas (e.g. 21000).
	MarkFullProbeGas uint64

	// FoldCommutative reverts the delta-aware relaxation: when true, commutative
	// balance-delta writes (CommWriteSet) are treated as ordinary conflicting
	// writes (WAW-gated), reproducing the pre-fix "respect-WAW" schedule. Used to
	// A/B the deterministic executor on skip-WAW vs respect-WAW blocks. Default
	// false (skip WAW, the production behavior).
	FoldCommutative bool

	// LazyOpenWarmFrac (ExecLazyOpen only): fraction of lanes pre-opened at
	// block start, rounded up — ceil(frac*W) lanes accept placements from the
	// first transaction on, and only the remaining ceil((1-frac)*W) lanes are
	// held in reserve for candidates that fit no opened lane. 0 keeps the fully
	// lazy behavior (the first tx opens lane 0, reserve = W-1).
	LazyOpenWarmFrac float64

	// StrandedGasTolerance and AllowStranding set the stranded-gap guard,
	// which is on unless AllowStranding is set.
	//
	// With deferred gas, a placement can leave gaps on a worker's clock that
	// can never be backfilled (see "Stranded gaps" in
	// cross_worker_tunable_helpers.go). The guard declines an execution
	// placement that would strand more than StrandedGasTolerance of a
	// worker's idle clock gas, by the estimate of newlyStrandedGas. A
	// candidate with no other placement is deferred to a later block, as one
	// that fits nowhere is; the block stays open. Zero selects
	// DefaultStrandedGasTolerance; 1 is the strictest setting.
	//
	// The guard never declines the first transaction of a block: on an empty
	// worker a placement at the start of the clock opens no gap.
	StrandedGasTolerance uint64
	// BackfillDeferredRatio is what the guard's estimate assumes of the
	// transactions that would backfill a gap: how much gas they defer for
	// each gas they put on the clock. A gap can be backfilled as far as the
	// worker has room for that deferred gas. Zero selects
	// DefaultBackfillDeferredRatio. It is a property of the workload, not of
	// the block: the guard goes by it from the first transaction on, whether
	// or not the block has deferred anything yet.
	BackfillDeferredRatio float64
	// AllowStranding turns the stranded-gap guard off: every placement that
	// the rules allow is taken, as before the guard.
	AllowStranding bool
}

// DefaultStrandedGasTolerance is the stranded-gap guard's tolerance when
// CrossWorkerTunableConfig.StrandedGasTolerance is zero. Declining costs
// something too: a declined transaction waits for a later block, and a chain
// of dependent transactions gets through fewer of its links per block. Small
// strandings are not worth that. 500,000 gas is 2.5% of a 20M-gas worker.
const DefaultStrandedGasTolerance uint64 = 500_000

// DefaultBackfillDeferredRatio is the stranded-gap guard's
// CrossWorkerTunableConfig.BackfillDeferredRatio when that is zero: 0.91 gas
// deferred for each gas on the clock.
//
// It is an estimate, from the per-instruction latency profile of 62.1 million
// mainnet transactions (repacked blocks 67,000,001-67,031,873; the profile's
// op-latency-breakdown-rows.csv: each row's count times its gas). Split the way
// the deterministic executors split it, the gas the transactions pay puts
// 1.97e12 on the execute tasks' clock and defers 1.80e12: intrinsic gas beyond
// parallel.IntrinsicClockGas (60% of the deferred gas), SSTORE beyond three
// SLOADs (31%), LOG beyond its clock gas (7%) and code deposits beyond 0.6%
// (2%). Validate tasks' clock gas is left out, as transactions do not pay it.
// Predicate gas, which the profile does not time, would add 0.01.
//
// The default was 0.32 while only SSTORE gas beyond one SLOAD and LOG gas were
// deferred: a capture's transactions averaged 0.26 with SSTORE alone (its
// txlog.csv: sum(deferred_gas) / sum(sched_gas - deferred_gas)), and LOG was
// estimated to add 17%. The same rows put that rule at 0.25. They count gas
// before refunds, so they put more gas on the clock than a capture does, and
// a capture may well come out above 0.91. Recompute it from the next capture.
const DefaultBackfillDeferredRatio = 0.91

// backfillRatioClockGas is the clock gas that the configured ratio is turned
// into an amount of deferred gas for (see deferredRatio).
const backfillRatioClockGas = 1_000_000

type CrossWorkerTunablePolicy struct {
	constraints Constraints
	config      CrossWorkerTunableConfig
	// crossBlockState is the block under construction: the workers' queues
	// and the per-worker gas limit they are held to.
	crossBlockState
	placed      []PackedTx
	priorWriteV map[string]uint64
	priorReadV  map[string]uint64
	// priorCommWriteV is the per-key index for commutative balance-delta writes,
	// kept separate from priorWriteV so a candidate's own commutative writes can
	// gate on prior reads/absolute-sets without gating on prior commutative writes
	// (delta-vs-delta commutes). Reads still consult it (RAW). See PushCandidate.
	priorCommWriteV map[string]uint64
	// priorWriteDepth mirrors priorWriteV: the RAW dependency depth of the latest
	// writer of each key. A candidate's depth is 1 + max(priorWriteDepth) over the
	// keys it reads, computed for free in the same loop that derives execFloor from
	// priorWriteV. blockMaxDepth is the running longest RAW chain, stamped onto
	// PackedBlock.LongestChain at flush. (Repack never commits a tx before a tx it
	// RAW-depends on, so the latest writer seen is the predecessor — no sort.)
	priorWriteDepth map[string]int
	blockMaxDepth   int
	// priorWriteGas / priorWriteTime mirror priorWriteDepth for the gas- and
	// time-weighted critical paths: the summed scheduler gas / execution nanos of
	// the latest writer of each key. blockMaxGasDepth / blockMaxTimeDepth are the
	// running maxima, stamped onto PackedBlock.LongestGasChain/LongestTimeChain.
	priorWriteGas     map[string]uint64
	priorWriteTime    map[string]int64
	blockMaxGasDepth  uint64
	blockMaxTimeDepth int64
	// deferredRead / deferredWrite accumulate the access sets of candidates the
	// emit-trigger probe deferred to keep the current block open. Any later
	// candidate conflicting with this union must also defer, so source order is
	// never inverted between a conflicting pair (correctness — see
	// MarkFullProbeGas). Both reset per block in resetCurrent.
	deferredRead  AccessSet
	deferredWrite AccessSet
	// deferredSenders holds the senders whose transactions have been probe-
	// deferred in the current block, used by ProbeTaintSender to keep each
	// sender's later transactions in nonce order.
	deferredSenders map[common.Address]struct{}
	// debug, when non-nil, observes every deferral and natural-seal decision
	// (see cross_worker_debug.go). Nil in production; SetDebugHook installs it.
	debug func(CrossWorkerDebugEvent)
	// lazyOpenWarm is the number of lanes pre-opened at block start for
	// ExecLazyOpen (ceil(LazyOpenWarmFrac * Workers)); lanes with workerID below
	// it count as opened even while empty. 0 = fully lazy.
	lazyOpenWarm int
	// strandGuard is whether the stranded-gap guard is on,
	// strandedGasTolerance what it tolerates, and backfill the ratio its
	// estimate goes by (see CrossWorkerTunableConfig.StrandedGasTolerance and
	// BackfillDeferredRatio). backfill is the zero ratio with the guard off,
	// under which nothing counts as stranded.
	strandGuard          bool
	strandedGasTolerance uint64
	backfill             deferredRatio
}

func (p *CrossWorkerTunablePolicy) Name() string { return p.config.PolicyName }

func NewCrossWorkerTunablePolicy(constraints Constraints, config CrossWorkerTunableConfig) (*CrossWorkerTunablePolicy, error) {
	constraints, err := NormalizeConstraints(constraints)
	if err != nil {
		return nil, err
	}
	if constraints.Workers <= 0 {
		return nil, fmt.Errorf("workers must be positive")
	}
	if config.PolicyName == "" {
		config.PolicyName = "cross_worker_tunable"
	}
	p := &CrossWorkerTunablePolicy{constraints: constraints, config: config}
	if config.LazyOpenWarmFrac > 0 {
		warm := int(math.Ceil(config.LazyOpenWarmFrac * float64(constraints.Workers)))
		if warm > int(constraints.Workers) {
			warm = int(constraints.Workers)
		}
		p.lazyOpenWarm = warm
	}
	p.strandGuard = !config.AllowStranding
	p.strandedGasTolerance = config.StrandedGasTolerance
	if p.strandedGasTolerance == 0 {
		p.strandedGasTolerance = DefaultStrandedGasTolerance
	}
	ratio := config.BackfillDeferredRatio
	if ratio == 0 {
		ratio = DefaultBackfillDeferredRatio
	}
	// The ratio has to come out as a whole, non-zero amount of deferred gas.
	if !(ratio >= 1.0/backfillRatioClockGas && ratio <= 1e6) {
		return nil, fmt.Errorf("backfill deferred ratio %v is not between %v and 1e6", ratio, 1.0/backfillRatioClockGas)
	}
	if p.strandGuard {
		p.backfill = deferredRatio{deferredGas: uint64(math.Round(ratio * backfillRatioClockGas)), clockGas: backfillRatioClockGas}
	}
	p.resetCurrent()
	return p, nil
}

func (p *CrossWorkerTunablePolicy) PushCandidate(candidate Candidate) (PushResult, error) {
	if candidate.Tx == nil {
		return PushResult{}, fmt.Errorf("nil tx at sequence %d", candidate.Sequence)
	}
	txGasLimit := candidate.Tx.Gas()
	txGasUsed := candidate.Metadata.EffectiveGas(txGasLimit)
	// What the execution task needs from a worker: room on its clock for the
	// transaction's clock gas, and room below its gas limit for the
	// transaction's deferred gas and for its gas limit (see findGap).
	exec := execRequest{
		clockGas:    candidate.Metadata.ClockGas(txGasLimit),
		deferredGas: candidate.Metadata.EffectiveDeferredGas(),
		txGasLimit:  txGasLimit,
	}

	var execFloor, validateFloor uint64
	depth := 1 // RAW dependency depth: 1 + max depth of the latest writer of any key read
	var predGas uint64
	var predTime int64
	for k := range candidate.Metadata.ReadSet {
		// R-vs-W (RAW): a reader depends on the latest writer of the key, whether
		// that write was absolute or a commutative delta.
		if v, ok := p.priorWriteV[k]; ok && afterValidation(v) > execFloor {
			execFloor = afterValidation(v)
		}
		if v, ok := p.priorCommWriteV[k]; ok && afterValidation(v) > execFloor {
			execFloor = afterValidation(v)
		}
		if d := p.priorWriteDepth[k]; d+1 > depth {
			depth = d + 1
		}
		// Gas/time chains follow the same RAW edges but sum weights; each picks its
		// own max-weight predecessor independently of the hop-count depth.
		if g := p.priorWriteGas[k]; g > predGas {
			predGas = g
		}
		if t := p.priorWriteTime[k]; t > predTime {
			predTime = t
		}
	}
	gasDepth := predGas + txGasUsed
	timeDepth := predTime + candidate.Metadata.ExecNanos
	// Non-commutative writes (W-vs-W / W-vs-R): conflict with prior writes of any
	// kind and with prior reads.
	for k := range candidate.Metadata.WriteSet {
		if v, ok := p.priorWriteV[k]; ok && afterValidation(v) > validateFloor {
			validateFloor = afterValidation(v)
		}
		if v, ok := p.priorCommWriteV[k]; ok && afterValidation(v) > validateFloor {
			validateFloor = afterValidation(v)
		}
		if v, ok := p.priorReadV[k]; ok && afterValidation(v) > validateFloor {
			validateFloor = afterValidation(v)
		}
	}
	// Commutative balance-delta writes: conflict with prior absolute writes
	// (delta-after-set) and prior reads (delta-after-read), but NOT with prior
	// commutative deltas to the same balance — those commute, so no WAW. This is
	// what frees every tx from the spurious coinbase-reward WAW chain.
	for k := range candidate.Metadata.CommWriteSet {
		if v, ok := p.priorWriteV[k]; ok && afterValidation(v) > validateFloor {
			validateFloor = afterValidation(v)
		}
		if v, ok := p.priorReadV[k]; ok && afterValidation(v) > validateFloor {
			validateFloor = afterValidation(v)
		}
		if p.config.FoldCommutative {
			if v, ok := p.priorCommWriteV[k]; ok && afterValidation(v) > validateFloor {
				validateFloor = afterValidation(v)
			}
		}
	}
	// Emit-trigger correctness gate: if the probe has deferred an earlier
	// candidate that this one conflicts with, this candidate must defer too —
	// placing it now would commit it ahead of the earlier conflicting candidate
	// and invert sequential order. Independent candidates fall through and keep
	// filling the block.
	if p.config.MarkFullProbeGas > 0 && p.mustDeferForOrder(candidate) {
		p.debugDefer(candidate, CWReasonOrder, execFloor, validateFloor, p.constraints.GasLimit)
		return p.deferred(candidate), nil
	}

	// minSingletonGas is the smallest per-worker budget that can host this
	// candidate alone. It must fit BOTH the execution task (worst-case
	// reservation txGasLimit) AND the validation task, which is placed at eEnd+1
	// (the validateFloor, see below) and spans validationGasPerTx. The old value
	// (txGasLimit+validationGasPerTx) left no slot for V above an execution that
	// ends near txGasLimit, so chooseValWorker returned -1 on every worker and an
	// oversized candidate was deferred to pending forever — never emitted. The
	// extra +1 is the eEnd->validateFloor commit-boundary bump.
	minSingletonGas := txGasLimit + 1 + validationGasPerTx

	// Knob C2: defer an oversized singleton when the current block already holds
	// work, so it gets its own block rather than inflating this block's
	// capacity denominator across all workers.
	if p.config.DeferOversizedSingleton && minSingletonGas > p.constraints.GasLimit && len(p.placed) > 0 {
		p.debugDefer(candidate, CWReasonOversized, execFloor, validateFloor, p.constraints.GasLimit)
		return p.deferred(candidate), nil
	}

	queueGasLimit := p.constraints.GasLimit
	if queueGasLimit < minSingletonGas {
		queueGasLimit = minSingletonGas
	}

	eWorker, eStart, ePrevEnd, declined := p.chooseExecWorker(execFloor, exec, queueGasLimit)
	if eWorker < 0 {
		// A candidate that the stranded-gap guard left without a placement is
		// handled as one that fits nowhere, under its own reason.
		reason := CWReasonNoFitExec
		if declined {
			reason = CWReasonStrand
		}
		return p.handleNoFit(candidate, reason, execFloor, validateFloor, exec, queueGasLimit)
	}
	eEnd := eStart + exec.clockGas

	// Knob C1: if admitting this candidate would idle too large a fraction of
	// the chosen worker's remaining range, defer it. Only meaningful on a
	// non-empty block (a fresh block has zero floors and zero gap), so deferral
	// always has a future block to retry against.
	if p.config.GapDeferFrac > 0 && len(p.placed) > 0 {
		idle := eStart - ePrevEnd
		remaining := queueGasLimit - ePrevEnd
		if remaining > 0 && float64(idle) > p.config.GapDeferFrac*float64(remaining) {
			p.debugDefer(candidate, CWReasonGap, execFloor, validateFloor, queueGasLimit)
			return p.deferred(candidate), nil
		}
	}

	if eEnd+1 > validateFloor {
		validateFloor = eEnd + 1
	}
	// The execution task is not on its worker yet while the validation task is
	// placed, so the search is told what it will defer there.
	vWorker, vStart := p.chooseValWorker(pendingExec{worker: eWorker, deferredGas: exec.deferredGas}, validateFloor, queueGasLimit)
	if vWorker < 0 {
		return p.handleNoFit(candidate, CWReasonNoFitVal, execFloor, validateFloor, exec, queueGasLimit)
	}
	vEnd := vStart + validationGasPerTx
	p.queues[eWorker].insertTask(queueEntry{startGas: eStart, endGas: eEnd, txGasLimit: exec.txGasLimit, deferredGas: exec.deferredGas})
	p.queues[vWorker].insertTask(queueEntry{startGas: vStart, endGas: vEnd})

	packed := PackedTx{
		Candidate: candidate,
		Execute:   Placement{WorkerID: eWorker, StartGas: eStart, EndGas: eEnd},
		Validate:  Placement{WorkerID: vWorker, StartGas: vStart, EndGas: vEnd},
	}
	p.insertPlaced(packed)
	p.indexPlaced(candidate.Metadata, vStart, depth, gasDepth, timeDepth)
	if queueGasLimit > p.blockGasLimit {
		p.blockGasLimit = queueGasLimit
	}
	return PushResult{CandidateIncluded: true}, nil
}

// chooseExecWorker returns (worker, startGas, prevEnd, declined). prevEnd is
// the end of the task immediately preceding the chosen slot (or 0), used by
// Knob C1. declined reports that the stranded-gap guard turned down a
// placement that the rules allow; with worker -1 it is why the candidate has
// no placement.
func (p *CrossWorkerTunablePolicy) chooseExecWorker(execFloor uint64, exec execRequest, queueGasLimit uint64) (int, uint64, uint64, bool) {
	best := -1
	var bestStart, bestPrevEnd uint64
	var bestKey execRankKey
	declined := false
	for i := range p.queues {
		q := &p.queues[i]
		startGas, gap, ok := p.findGap(i, execFloor, exec, queueGasLimit)
		// Pass over the positions that would strand too much of the worker's
		// idle clock gas, for the next one up on the same worker.
		for ok && p.newlyStrandedGas(i, startGas, exec, queueGasLimit, p.backfill) > p.strandedGasTolerance {
			declined = true
			var resume uint64
			if resume, ok = q.endOfTaskFrom(startGas); ok {
				startGas, gap, ok = p.findGap(i, resume, exec, queueGasLimit)
			}
		}
		if !ok {
			continue
		}
		key := p.execKey(gap, startGas, startGas+exec.clockGas, q.maxEnd(), q.workerID)
		if best == -1 || key.less(bestKey) {
			best = i
			bestStart = startGas
			bestPrevEnd = startGas - gap
			bestKey = key
		}
	}
	if best == -1 {
		return -1, 0, 0, declined
	}
	return best, bestStart, bestPrevEnd, declined
}

// execRankKey is a 4-level lexicographic ranking key for exec-worker selection,
// all levels compared ascending (descending components are stored negated). The
// strategy decides what each level holds; see execKey.
type execRankKey struct{ a, b, c, d int64 }

func (k execRankKey) less(o execRankKey) bool {
	if k.a != o.a {
		return k.a < o.a
	}
	if k.b != o.b {
		return k.b < o.b
	}
	if k.c != o.c {
		return k.c < o.c
	}
	return k.d < o.d
}

func (p *CrossWorkerTunablePolicy) execKey(gap, startGas, endAfter, loadBefore uint64, workerID int) execRankKey {
	switch p.config.Exec {
	case ExecBestFit:
		// Tightest fit: prefer the highest startGas (consolidate onto fuller
		// workers, keep emptier workers free for large future candidates).
		return execRankKey{a: int64(gap), b: -int64(startGas), c: int64(workerID)}
	case ExecWorstFit:
		// Spread: prefer the worker that ends emptiest after placement.
		return execRankKey{a: int64(gap), b: int64(endAfter), c: int64(workerID)}
	case ExecLeastLoaded:
		// Balance primary: emptiest worker first, then smallest gap.
		return execRankKey{a: int64(loadBefore), b: int64(gap), c: int64(workerID)}
	case ExecMinGapLoadTie:
		// Backfill primary (min gap), but spread on ties by least-loaded worker.
		return execRankKey{a: int64(gap), b: int64(loadBefore), c: int64(workerID)}
	case ExecLazyOpen:
		// Opened lanes first at the earliest feasible start; a reserve lane is a
		// last resort, so the reserve shrinks only when nothing opened fits. A
		// lane is opened when it holds work or sits in the pre-opened warm prefix
		// (lazyOpenWarm). Among reserve lanes startGas ties at the floor, so
		// workerID picks the first one.
		reserved := int64(0)
		if loadBefore == 0 && workerID >= p.lazyOpenWarm {
			reserved = 1
		}
		if !p.strandGuard {
			return execRankKey{a: reserved, b: int64(startGas), c: int64(workerID)}
		}
		// A candidate that a dependency keeps from starting earlier has the
		// same start on every lane that is free there. Of those, take the lane
		// where the task below it ends closest: the placement opens the
		// smallest gap there, and a small gap is less to backfill.
		return execRankKey{a: reserved, b: int64(startGas), c: int64(gap), d: int64(workerID)}
	default: // ExecMinGap
		return execRankKey{a: int64(gap), b: int64(startGas), c: int64(workerID)}
	}
}

// pendingExec is the candidate's execution task while its validation task is
// being placed: chosen, but not on its worker's queue yet.
type pendingExec struct {
	worker      int
	deferredGas uint64
}

// chooseValWorker selects the validation worker subject to the Val strategy.
func (p *CrossWorkerTunablePolicy) chooseValWorker(exec pendingExec, validateFloor, queueGasLimit uint64) (int, uint64) {
	switch p.config.Val {
	case ValSameWorker:
		return p.valOnWorker(exec.worker, exec, validateFloor, queueGasLimit)
	case ValSameWorkerPreferred:
		if w, start := p.valOnWorker(exec.worker, exec, validateFloor, queueGasLimit); w >= 0 {
			return w, start
		}
		return p.valMinGap(exec, validateFloor, queueGasLimit)
	case ValEarliest:
		return p.valEarliest(exec, validateFloor, queueGasLimit)
	case ValLocalElseEarliest:
		if w, start := p.valOnWorker(exec.worker, exec, validateFloor, queueGasLimit); w >= 0 {
			return w, start
		}
		return p.valEarliest(exec, validateFloor, queueGasLimit)
	default: // ValMinGap
		return p.valMinGap(exec, validateFloor, queueGasLimit)
	}
}

// valEarliest selects the worker whose feasible V start is the globally lowest
// (ties by workerID): the earliest possible commit position for this tx. A low
// commit raises later WAR/WAW dependents' floors by less. Cf. valMinGap, which
// minimizes the idle gap rather than the absolute start.
func (p *CrossWorkerTunablePolicy) valEarliest(exec pendingExec, validateFloor, queueGasLimit uint64) (int, uint64) {
	best := -1
	var bestStart uint64
	for i := range p.queues {
		q := &p.queues[i]
		start, _, ok := p.findValGapFor(q, exec, validateFloor, queueGasLimit)
		if !ok {
			continue
		}
		if best == -1 || start < bestStart || (start == bestStart && q.workerID < p.queues[best].workerID) {
			best = i
			bestStart = start
		}
	}
	return best, bestStart
}

func (p *CrossWorkerTunablePolicy) valOnWorker(worker int, exec pendingExec, validateFloor, queueGasLimit uint64) (int, uint64) {
	q := &p.queues[worker]
	start, _, ok := p.findValGapFor(q, exec, validateFloor, queueGasLimit)
	if !ok {
		return -1, 0
	}
	return worker, start
}

func (p *CrossWorkerTunablePolicy) valMinGap(exec pendingExec, validateFloor, queueGasLimit uint64) (int, uint64) {
	best := -1
	var bestStart, bestGap uint64
	for i := range p.queues {
		q := &p.queues[i]
		start, gap, ok := p.findValGapFor(q, exec, validateFloor, queueGasLimit)
		if !ok {
			continue
		}
		if best == -1 || rankBetter(gap, start, q.workerID, bestGap, bestStart, p.queues[best].workerID) {
			best = i
			bestStart = start
			bestGap = gap
		}
	}
	return best, bestStart
}

// findValGapFor runs the validation-gap search on one worker's queue, against
// this policy's placed slice for Rule 3 collision resolution. On the worker
// that will host the candidate's execution task it counts the gas that task
// defers.
func (p *CrossWorkerTunablePolicy) findValGapFor(q *crossQueueState, exec pendingExec, lo, queueGasLimit uint64) (uint64, uint64, bool) {
	var pendingDeferredGas uint64
	if q.workerID == exec.worker {
		pendingDeferredGas = exec.deferredGas
	}
	return p.findValGap(p.placed, q.workerID, lo, queueGasLimit, pendingDeferredGas)
}

func (p *CrossWorkerTunablePolicy) indexPlaced(meta TxMetadata, valStart uint64, depth int, gasDepth uint64, timeDepth int64) {
	for k := range meta.WriteSet {
		if cur, ok := p.priorWriteV[k]; !ok || valStart > cur {
			p.priorWriteV[k] = valStart
			p.priorWriteDepth[k] = depth // depth of the new latest writer of k
			p.priorWriteGas[k] = gasDepth
			p.priorWriteTime[k] = timeDepth
		}
	}
	for k := range meta.CommWriteSet {
		if cur, ok := p.priorCommWriteV[k]; !ok || valStart > cur {
			p.priorCommWriteV[k] = valStart
		}
		// A later reader of this balance RAW-depends on this delta writer, so keep
		// the RAW chain bookkeeping current under the index reads consult.
		if cur, ok := p.priorWriteDepth[k]; !ok || depth > cur {
			p.priorWriteDepth[k] = depth
		}
		if gasDepth > p.priorWriteGas[k] {
			p.priorWriteGas[k] = gasDepth
		}
		if timeDepth > p.priorWriteTime[k] {
			p.priorWriteTime[k] = timeDepth
		}
	}
	for k := range meta.ReadSet {
		if cur, ok := p.priorReadV[k]; !ok || valStart > cur {
			p.priorReadV[k] = valStart
		}
	}
	if depth > p.blockMaxDepth {
		p.blockMaxDepth = depth
	}
	if gasDepth > p.blockMaxGasDepth {
		p.blockMaxGasDepth = gasDepth
	}
	if timeDepth > p.blockMaxTimeDepth {
		p.blockMaxTimeDepth = timeDepth
	}
}

func (p *CrossWorkerTunablePolicy) insertPlaced(packed PackedTx) {
	at := sortSearchPlaced(p.placed, packed.Validate.StartGas)
	p.placed = append(p.placed, PackedTx{})
	copy(p.placed[at+1:], p.placed[at:len(p.placed)-1])
	p.placed[at] = packed
}

func (p *CrossWorkerTunablePolicy) handleNoFit(
	candidate Candidate,
	reason string,
	execFloor, validateFloor uint64,
	exec execRequest,
	queueGasLimit uint64,
) (PushResult, error) {
	fullBefore := 0
	if p.debug != nil {
		fullBefore = p.debugCountFull()
	}
	p.markFullForCandidate(execFloor, exec, queueGasLimit)
	if allCrossQueuesFull(p.queues) {
		if len(p.placed) == 0 {
			return PushResult{}, fmt.Errorf("candidate at sequence %d does not fit on any worker (execFloor=%d, queueGasLimit=%d)", candidate.Sequence, execFloor, queueGasLimit)
		}
		if p.debug != nil {
			p.debug(CrossWorkerDebugEvent{
				Kind:          CWDebugSeal,
				Reason:        reason,
				Seq:           candidate.Sequence,
				Sender:        candidate.Sender,
				TxGasLimit:    candidate.Tx.Gas(),
				SchedGas:      candidate.Metadata.EffectiveGas(candidate.Tx.Gas()),
				DeferredGas:   exec.deferredGas,
				ExecFloor:     execFloor,
				ValidateFloor: validateFloor,
				QueueGasLimit: queueGasLimit,
				QueueMaxEnd:   p.debugQueueSnapshot(),
				FullBefore:    fullBefore,
				FullAfter:     p.debugCountFull(),
				PlacedTxs:     len(p.placed),
			})
		}
		block, schedule := p.flush()
		return PushResult{EmittedBlock: block, EmittedSchedule: schedule}, nil
	}
	// Block stays open and this candidate is deferred.
	if p.debug != nil {
		p.debug(CrossWorkerDebugEvent{
			Kind:          CWDebugDefer,
			Reason:        reason,
			Seq:           candidate.Sequence,
			Sender:        candidate.Sender,
			TxGasLimit:    candidate.Tx.Gas(),
			SchedGas:      candidate.Metadata.EffectiveGas(candidate.Tx.Gas()),
			DeferredGas:   exec.deferredGas,
			ExecFloor:     execFloor,
			ValidateFloor: validateFloor,
			QueueGasLimit: queueGasLimit,
			QueueMaxEnd:   p.debugQueueSnapshot(),
			FullBefore:    fullBefore,
			FullAfter:     p.debugCountFull(),
			PlacedTxs:     len(p.placed),
		})
	}
	return p.deferred(candidate), nil
}

// deferred returns the "not included" result for a candidate the policy is
// deferring, recording the deferral into the probe taint sets when the
// emit-trigger probe is active. Every deferral path (the order gate, oversized
// and gap deferrals, and no-fit) funnels through here so that later candidates
// which must stay behind this one — per ProbeTaint — always defer too,
// regardless of WHY this candidate was deferred. Otherwise a deferral that
// skipped recording could let a later conflicting/same-sender candidate commit
// ahead of it and invert source order.
func (p *CrossWorkerTunablePolicy) deferred(candidate Candidate) PushResult {
	if p.config.MarkFullProbeGas > 0 {
		p.recordDeferred(candidate)
	}
	return PushResult{CandidateIncluded: false}
}

// mustDeferForOrder reports whether a candidate must defer because the probe has
// already deferred an earlier candidate it cannot be placed ahead of. Under
// ProbeTaintConflict this is any read/write conflict (full sequential
// semantics); under ProbeTaintSender it is only a same-sender (nonce-order)
// dependency.
func (p *CrossWorkerTunablePolicy) mustDeferForOrder(candidate Candidate) bool {
	if p.config.ProbeTaint == ProbeTaintSender {
		_, ok := p.deferredSenders[candidate.Sender]
		return ok
	}
	meta := candidate.Metadata
	return Overlaps(meta.ReadSet, p.deferredWrite) ||
		Overlaps(meta.WriteSet, p.deferredWrite) ||
		Overlaps(meta.WriteSet, p.deferredRead)
}

// recordDeferred remembers a probe-deferred candidate so mustDeferForOrder can
// keep later dependent candidates behind it.
func (p *CrossWorkerTunablePolicy) recordDeferred(candidate Candidate) {
	if p.config.ProbeTaint == ProbeTaintSender {
		p.deferredSenders[candidate.Sender] = struct{}{}
		return
	}
	for k := range candidate.Metadata.ReadSet {
		p.deferredRead[k] = struct{}{}
	}
	for k := range candidate.Metadata.WriteSet {
		p.deferredWrite[k] = struct{}{}
	}
}

func (p *CrossWorkerTunablePolicy) markFullForCandidate(execFloor uint64, exec execRequest, queueGasLimit uint64) {
	// By default a queue is "full" when it cannot host the current candidate's
	// worst-case reservation. With MarkFullProbeGas set, fullness is judged
	// against a small fixed probe instead, so a large no-fit candidate defers
	// (the block stays open for smaller candidates) rather than forcing an emit.
	// The probe stands for a minimal transaction, which defers nothing.
	probe := exec
	if p.config.MarkFullProbeGas > 0 {
		probe = execRequest{txGasLimit: p.config.MarkFullProbeGas, clockGas: p.config.MarkFullProbeGas}
	}
	for i := range p.queues {
		q := &p.queues[i]
		if q.maxEnd() < execFloor {
			continue
		}
		if _, _, ok := p.findGap(i, 0, probe, queueGasLimit); !ok {
			q.isFull = true
		}
	}
}

func (p *CrossWorkerTunablePolicy) ForceEmitCurrent() (*PackedBlock, *blockexecutor.Schedule, error) {
	if len(p.placed) == 0 {
		return nil, nil, nil
	}
	block, schedule := p.flush()
	return block, schedule, nil
}

func (p *CrossWorkerTunablePolicy) flush() (*PackedBlock, *blockexecutor.Schedule) {
	block := PackedBlock{
		GasLimit:         p.blockGasLimit,
		Txs:              make([]PackedTx, len(p.placed)),
		QueueGasUsed:     make([]uint64, p.constraints.Workers),
		QueueDeferredGas: make([]uint64, p.constraints.Workers),
		LongestChain:     p.blockMaxDepth,
		LongestGasChain:  p.blockMaxGasDepth,
		LongestTimeChain: p.blockMaxTimeDepth,
	}
	copy(block.Txs, p.placed)
	block.SortByValidatePosition()
	for w := range p.queues {
		block.QueueGasUsed[w] = p.queues[w].maxEnd()
		block.QueueDeferredGas[w] = p.queues[w].deferredGas
	}
	schedule := scheduleFromBlock(&block)
	p.resetCurrent()
	return &block, schedule
}

func (p *CrossWorkerTunablePolicy) resetCurrent() {
	p.crossBlockState = newCrossBlockState(int(p.constraints.Workers), p.constraints.GasLimit)
	clear(p.placed)
	p.placed = p.placed[:0]
	p.priorWriteV = make(map[string]uint64)
	p.priorReadV = make(map[string]uint64)
	p.priorCommWriteV = make(map[string]uint64)
	p.priorWriteDepth = make(map[string]int)
	p.blockMaxDepth = 0
	p.priorWriteGas = make(map[string]uint64)
	p.priorWriteTime = make(map[string]int64)
	p.blockMaxGasDepth = 0
	p.blockMaxTimeDepth = 0
	p.deferredRead = make(AccessSet)
	p.deferredWrite = make(AccessSet)
	p.deferredSenders = make(map[common.Address]struct{})
}

func (p *CrossWorkerTunablePolicy) GasLimit() uint64   { return p.constraints.GasLimit }
func (p *CrossWorkerTunablePolicy) NumWorkers() uint64 { return p.constraints.Workers }
