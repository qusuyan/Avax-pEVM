package repack

import (
	"fmt"
	"math"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
)

// CrossWorkerTunablePolicy is the per-worker (cross-worker) packing policy,
// registered as "cw_lazyopen75". It places each candidate's execution task and
// validation task on per-worker gas-interval queues (the interval primitives
// live in cross_worker_tunable_helpers.go and schedule_common.go) and emits each
// PackedBlock together with its prebuilt schedule.
//
// Execution placement uses lazy lane opening: a candidate goes on an
// already-opened (non-empty) lane whenever one fits, at the lowest feasible
// start gas, and the next empty lane (lowest workerID) is opened only when no
// opened lane can host it. The first ceil(LazyOpenWarmFrac*W) lanes count as
// opened from block start; the remaining lanes stay in reserve as dedicated
// homes for large-reservation singletons instead of being nibbled by small
// fills (see the cw_lazyopen75 entry of tunableConfigs in registry.go).
//
// Validation placement tries the execution task's worker first and falls back
// to the min-gap cross-worker search only when V does not fit there.
// Scattering validation tasks across workers at the gas positions dictated by
// each E's end fragments whichever low-ID worker absorbs them and caps
// utilization near 50% even on a conflict-free stream; keeping each V local to
// its E worker removes that fragmentation, while the fallback still lets the
// topmost E on a worker validate elsewhere instead of forcing a premature emit.

// CrossWorkerTunableConfig is a named CrossWorkerTunablePolicy configuration.
type CrossWorkerTunableConfig struct {
	PolicyName string

	// LazyOpenWarmFrac: fraction of lanes pre-opened at block start, rounded
	// up — ceil(frac*W) lanes accept placements from the first transaction on,
	// and only the remaining ceil((1-frac)*W) lanes are held in reserve for
	// candidates that fit no opened lane. 0 keeps the fully lazy behavior (the
	// first tx opens lane 0, reserve = W-1).
	LazyOpenWarmFrac float64
}

type CrossWorkerTunablePolicy struct {
	constraints     Constraints
	config          CrossWorkerTunableConfig
	queues          []crossQueueState
	placed          []PackedTx
	currentGasLimit uint64
	priorWriteV     map[string]uint64
	priorReadV      map[string]uint64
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
	// debug, when non-nil, observes every deferral and natural-seal decision
	// (see cross_worker_debug.go). Nil in production; SetDebugHook installs it.
	debug func(CrossWorkerDebugEvent)
	// lazyOpenWarm is the number of lanes pre-opened at block start
	// (ceil(LazyOpenWarmFrac * Workers)); lanes with workerID below it count as
	// opened even while empty. 0 = fully lazy.
	lazyOpenWarm int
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
	p.resetCurrent()
	return p, nil
}

func (p *CrossWorkerTunablePolicy) PushCandidate(candidate Candidate) (PushResult, error) {
	if candidate.Tx == nil {
		return PushResult{}, fmt.Errorf("nil tx at sequence %d", candidate.Sequence)
	}
	txGasLimit := candidate.Tx.Gas()
	txGasUsed := candidate.Metadata.EffectiveGas(txGasLimit)

	// Conflict floors. priorWriteV, priorCommWriteV and priorReadV hold the
	// validation start gas V.startGas of the latest prior writer or reader of
	// each key. V's commit completes at V.startGas+1 (the validationGasPerTx
	// bump), and a floor of V.startGas+2 puts the dependent task strictly after
	// that commit in packed (gas, workerID) order, whatever the worker IDs. A
	// RAW reader's execution then sees the write without reexecuting, and a
	// WAW/WAR writer's validation passes the executor's Rule 3. (The paper's
	// Listing 4, in Appendix A, writes commitGas+1 with commitGas = V.startGas.)
	var execFloor, validateFloor uint64
	depth := 1 // RAW dependency depth: 1 + max depth of the latest writer of any key read
	var predGas uint64
	var predTime int64
	for k := range candidate.Metadata.ReadSet {
		// R-vs-W (RAW): a reader depends on the latest writer of the key, whether
		// that write was absolute or a commutative delta.
		if v, ok := p.priorWriteV[k]; ok && v+2 > execFloor {
			execFloor = v + 2
		}
		if v, ok := p.priorCommWriteV[k]; ok && v+2 > execFloor {
			execFloor = v + 2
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
		if v, ok := p.priorWriteV[k]; ok && v+2 > validateFloor {
			validateFloor = v + 2
		}
		if v, ok := p.priorCommWriteV[k]; ok && v+2 > validateFloor {
			validateFloor = v + 2
		}
		if v, ok := p.priorReadV[k]; ok && v+2 > validateFloor {
			validateFloor = v + 2
		}
	}
	// Commutative balance-delta writes: conflict with prior absolute writes
	// (delta-after-set) and prior reads (delta-after-read), but NOT with prior
	// commutative deltas to the same balance — those commute, so no WAW. This is
	// what frees every tx from the spurious coinbase-reward WAW chain.
	for k := range candidate.Metadata.CommWriteSet {
		if v, ok := p.priorWriteV[k]; ok && v+2 > validateFloor {
			validateFloor = v + 2
		}
		if v, ok := p.priorReadV[k]; ok && v+2 > validateFloor {
			validateFloor = v + 2
		}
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

	queueGasLimit := p.constraints.GasLimit
	if queueGasLimit < minSingletonGas {
		queueGasLimit = minSingletonGas
	}

	eWorker, eStart := p.chooseExecWorker(execFloor, txGasLimit, txGasUsed, queueGasLimit)
	if eWorker < 0 {
		return p.handleNoFit(candidate, CWReasonNoFitExec, execFloor, validateFloor, txGasLimit, txGasUsed, queueGasLimit)
	}
	eEnd := eStart + txGasUsed

	if eEnd+1 > validateFloor {
		validateFloor = eEnd + 1
	}
	vWorker, vStart := p.chooseValWorker(eWorker, validateFloor, queueGasLimit)
	if vWorker < 0 {
		return p.handleNoFit(candidate, CWReasonNoFitVal, execFloor, validateFloor, txGasLimit, txGasUsed, queueGasLimit)
	}
	vEnd := vStart + validationGasPerTx
	p.queues[eWorker].insertTask(eStart, eEnd)
	p.queues[vWorker].insertTask(vStart, vEnd)

	packed := PackedTx{
		Candidate: candidate,
		Execute:   Placement{WorkerID: eWorker, StartGas: eStart, EndGas: eEnd},
		Validate:  Placement{WorkerID: vWorker, StartGas: vStart, EndGas: vEnd},
	}
	p.insertPlaced(packed)
	p.indexPlaced(candidate.Metadata, vStart, depth, gasDepth, timeDepth)
	if queueGasLimit > p.currentGasLimit {
		p.currentGasLimit = queueGasLimit
	}
	return PushResult{CandidateIncluded: true}, nil
}

// chooseExecWorker returns (worker, startGas) for the candidate's execution
// task: the feasible placement with the lowest execKey, or (-1, 0) if none fits.
func (p *CrossWorkerTunablePolicy) chooseExecWorker(execFloor, txGasLimit, txGasUsed, queueGasLimit uint64) (int, uint64) {
	best := -1
	var bestStart uint64
	var bestKey execRankKey
	for i := range p.queues {
		q := &p.queues[i]
		startGas, _, ok := findGap(q.tasks, execFloor, txGasLimit, txGasUsed, queueGasLimit)
		if !ok {
			continue
		}
		key := p.execKey(startGas, q.maxEnd(), q.workerID)
		if best == -1 || key.less(bestKey) {
			best = i
			bestStart = startGas
			bestKey = key
		}
	}
	if best == -1 {
		return -1, 0
	}
	return best, bestStart
}

// execRankKey is a 3-level lexicographic ranking key for exec-worker selection,
// all levels compared ascending; see execKey for what each level holds.
type execRankKey struct{ a, b, c int64 }

func (k execRankKey) less(o execRankKey) bool {
	if k.a != o.a {
		return k.a < o.a
	}
	if k.b != o.b {
		return k.b < o.b
	}
	return k.c < o.c
}

// execKey ranks a feasible execution placement (lazy lane opening): opened
// lanes first at the earliest feasible start; a reserve lane is a last resort,
// so the reserve shrinks only when nothing opened fits. A lane is opened when
// it holds work or sits in the pre-opened warm prefix (lazyOpenWarm). Among
// reserve lanes startGas ties at the floor, so workerID picks the first one.
func (p *CrossWorkerTunablePolicy) execKey(startGas, loadBefore uint64, workerID int) execRankKey {
	reserved := int64(0)
	if loadBefore == 0 && workerID >= p.lazyOpenWarm {
		reserved = 1
	}
	return execRankKey{reserved, int64(startGas), int64(workerID)}
}

// chooseValWorker selects the validation worker: E's worker when V fits there,
// otherwise the min-gap placement across all workers.
func (p *CrossWorkerTunablePolicy) chooseValWorker(eWorker int, validateFloor, queueGasLimit uint64) (int, uint64) {
	if w, start := p.valOnWorker(eWorker, validateFloor, queueGasLimit); w >= 0 {
		return w, start
	}
	return p.valMinGap(validateFloor, queueGasLimit)
}

func (p *CrossWorkerTunablePolicy) valOnWorker(worker int, validateFloor, queueGasLimit uint64) (int, uint64) {
	q := &p.queues[worker]
	start, _, ok := p.findValGap(q.tasks, validateFloor, queueGasLimit, q.workerID)
	if !ok {
		return -1, 0
	}
	return worker, start
}

func (p *CrossWorkerTunablePolicy) valMinGap(validateFloor, queueGasLimit uint64) (int, uint64) {
	best := -1
	var bestStart, bestGap uint64
	for i := range p.queues {
		q := &p.queues[i]
		start, gap, ok := p.findValGap(q.tasks, validateFloor, queueGasLimit, q.workerID)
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

// findValGap runs the shared validation-gap search (findValGapWith in
// cross_worker_tunable_helpers.go) against this policy's placed slice for
// Rule 3 collision resolution.
func (p *CrossWorkerTunablePolicy) findValGap(tasks []queueEntry, lo, queueGasLimit uint64, workerID int) (uint64, uint64, bool) {
	return findValGapWith(p.placed, tasks, lo, queueGasLimit, workerID)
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
	execFloor, validateFloor, txGasLimit, txGasUsed, queueGasLimit uint64,
) (PushResult, error) {
	fullBefore := 0
	if p.debug != nil {
		fullBefore = p.debugCountFull()
	}
	p.markFullForCandidate(execFloor, txGasLimit, txGasUsed, queueGasLimit)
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
			ExecFloor:     execFloor,
			ValidateFloor: validateFloor,
			QueueGasLimit: queueGasLimit,
			QueueMaxEnd:   p.debugQueueSnapshot(),
			FullBefore:    fullBefore,
			FullAfter:     p.debugCountFull(),
			PlacedTxs:     len(p.placed),
		})
	}
	return PushResult{CandidateIncluded: false}, nil
}

// markFullForCandidate runs when a candidate fits nowhere. It marks every queue
// that cannot host the candidate's worst-case reservation at any position
// (findGap from gas 0), skipping queues whose maxEnd lies below the
// candidate's execFloor. Marks persist until the block is flushed, and
// handleNoFit emits the block once every queue is marked.
func (p *CrossWorkerTunablePolicy) markFullForCandidate(execFloor, txGasLimit, txGasUsed, queueGasLimit uint64) {
	// A queue is "full" when it cannot host the current candidate's worst-case
	// reservation at any position.
	for i := range p.queues {
		q := &p.queues[i]
		if q.maxEnd() < execFloor {
			continue
		}
		if _, _, ok := findGap(q.tasks, 0, txGasLimit, txGasUsed, queueGasLimit); !ok {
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
	gasLimit := p.constraints.GasLimit
	if p.currentGasLimit > gasLimit {
		gasLimit = p.currentGasLimit
	}
	block := PackedBlock{
		GasLimit:         gasLimit,
		Txs:              make([]PackedTx, len(p.placed)),
		QueueGasUsed:     make([]uint64, p.constraints.Workers),
		LongestChain:     p.blockMaxDepth,
		LongestGasChain:  p.blockMaxGasDepth,
		LongestTimeChain: p.blockMaxTimeDepth,
	}
	copy(block.Txs, p.placed)
	block.SortByValidatePosition()
	for w := range p.queues {
		block.QueueGasUsed[w] = p.queues[w].maxEnd()
	}
	schedule := scheduleFromBlock(&block)
	p.resetCurrent()
	return &block, schedule
}

func (p *CrossWorkerTunablePolicy) resetCurrent() {
	p.queues = make([]crossQueueState, p.constraints.Workers)
	for i := range p.queues {
		p.queues[i] = crossQueueState{workerID: i}
	}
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
	p.currentGasLimit = p.constraints.GasLimit
}

func (p *CrossWorkerTunablePolicy) GasLimit() uint64   { return p.constraints.GasLimit }
func (p *CrossWorkerTunablePolicy) NumWorkers() uint64 { return p.constraints.Workers }
