package repack

// seal_analysis.go replays a captured candidate stream exactly like
// ReplayCaptureWithOptions but with the cross-worker debug hook installed, so
// every emitted block is annotated with WHY it was sealed (the no-fit candidate
// that marked the last queue full, its floors and reservation size, the
// per-queue frontiers at seal time) and with the deferral traffic that built up
// while the block was open. It exists for the premature-seal investigation; see
// tests/repack/sealprobe.

// SealBlockRecord is one emitted block plus the decision context that closed it.
type SealBlockRecord struct {
	Index  int
	Forced bool

	TxCount       int
	SchedGas      uint64 // sum of scheduler gas over the block's txs
	ReceiptGas    uint64 // block.GasUsed(): the utilization numerator
	BlockGasLimit uint64 // packed.GasLimit (per worker; widened for oversized singletons)
	Workers       uint64
	Util          float64 // ReceiptGas / (BlockGasLimit * Workers), as in SummaryBuilder

	// Frontier geometry at emission, from PackedBlock.QueueGasUsed.
	SumMaxEnd  uint64 // Σ_w maxEnd(w): committed span including interior gaps
	TopFreeMax uint64 // max_w (BlockGasLimit - maxEnd(w)): the largest top slab left
	TopFreeSum uint64 // Σ_w (BlockGasLimit - maxEnd(w)): total unreachable-by-seal top space

	// Natural seals only (Forced=false, cross-worker policies): the candidate
	// whose no-fit sealed the block. Zero-valued for forced blocks and for
	// policies without the debug hook.
	SealSeq        uint64
	SealGasLimit   uint64
	SealSchedGas   uint64
	SealExecFloor  uint64
	SealValFloor   uint64
	SealFullBefore int    // queues already marked full before the sealer's own marking pass
	SealReason     string // CWReasonNoFitExec / CWReasonNoFitVal
	HasSeal        bool

	// Deferral traffic attributed to this block (events between the previous
	// emission and this one).
	DeferEvents      int // total defer events incl. pending re-offers
	DeferDistinct    int // distinct sequences deferred
	DeferNoFitExec   int
	DeferNoFitVal    int
	DeferOrder       int
	DeferGap         int
	DeferOversized   int
	MaxDeferGasLimit uint64

	// PendingAfter is the builder's pending-queue length right after this block
	// was emitted (deferred backlog carried forward).
	PendingAfter int

	// Packed retains the emitted packed block (placements included) so callers
	// can reconstruct per-worker occupancy; not serialized to CSV.
	Packed *PackedBlock
}

// SealBatchRecord tracks the deferred backlog at each source-batch boundary.
type SealBatchRecord struct {
	BatchIndex int
	Height     uint64
	PendingLen int
}

// SealProbeResult is the full output of one instrumented replay.
type SealProbeResult struct {
	Summary Summary
	Blocks  []SealBlockRecord
	Batches []SealBatchRecord
}

// ReplaySealProbe mirrors ReplayCaptureWithOptions (same production builder,
// same per-source-block loop) with the seal instrumentation attached. Works for
// any registered policy; the seal/defer annotations are populated only when the
// policy is a CrossWorkerTunablePolicy.
func ReplaySealProbe(events []CaptureEvent, policy Policy, constraints Constraints, startHeight uint64, opts ReplayOptions) (SealProbeResult, error) {
	candidates := make(map[uint64]*offlineCandidate)
	for i := range events {
		if rec := events[i].Candidate; rec != nil {
			candidates[rec.Sequence] = newOfflineCandidate(rec)
		}
	}

	assembler := newOfflineAssembler(candidates, startHeight)
	builder := NewTxnBatchBuilder(policy, assembler, constraints.LookaheadBatches)
	builder.SetPendingOrder(opts.PendingOrder)
	if err := builder.SetEmissionMode(opts.Emission); err != nil {
		return SealProbeResult{}, err
	}
	summaryBuilder := NewSummaryBuilder(policy.Name(), constraints)

	// Debug events buffered since the last emission; consumed per emitted block.
	var pendingEvents []CrossWorkerDebugEvent
	if cw, ok := policy.(*CrossWorkerTunablePolicy); ok {
		cw.SetDebugHook(func(ev CrossWorkerDebugEvent) {
			pendingEvents = append(pendingEvents, ev)
		})
	}

	var result SealProbeResult

	// consumeEvents folds buffered debug events into a block record. A natural
	// block owns the buffered prefix up to and including its seal event (events
	// after the seal happened against the freshly opened block); a forced block
	// owns whatever is buffered when it flushes.
	consumeEvents := func(rec *SealBlockRecord, natural bool) {
		cut := len(pendingEvents)
		if natural {
			cut = -1
			for i := range pendingEvents {
				if pendingEvents[i].Kind == CWDebugSeal {
					cut = i + 1
					break
				}
			}
			if cut == -1 {
				// Natural emission without a seal event (non-cross-worker policy or
				// an unexpected path): take everything.
				cut = len(pendingEvents)
			}
		}
		distinct := make(map[uint64]struct{})
		for _, ev := range pendingEvents[:cut] {
			switch ev.Kind {
			case CWDebugSeal:
				rec.HasSeal = true
				rec.SealSeq = ev.Seq
				rec.SealGasLimit = ev.TxGasLimit
				rec.SealSchedGas = ev.SchedGas
				rec.SealExecFloor = ev.ExecFloor
				rec.SealValFloor = ev.ValidateFloor
				rec.SealFullBefore = ev.FullBefore
				rec.SealReason = ev.Reason
			case CWDebugDefer:
				rec.DeferEvents++
				distinct[ev.Seq] = struct{}{}
				switch ev.Reason {
				case CWReasonNoFitExec:
					rec.DeferNoFitExec++
				case CWReasonNoFitVal:
					rec.DeferNoFitVal++
				case CWReasonOrder:
					rec.DeferOrder++
				case CWReasonGap:
					rec.DeferGap++
				case CWReasonOversized:
					rec.DeferOversized++
				}
				if ev.TxGasLimit > rec.MaxDeferGasLimit {
					rec.MaxDeferGasLimit = ev.TxGasLimit
				}
			}
		}
		rec.DeferDistinct = len(distinct)
		pendingEvents = pendingEvents[cut:]
	}

	observe := func(emitted []*EmittedBlock) {
		for _, eb := range emitted {
			_ = summaryBuilder.ObserveEmittedBlock(*eb.Packed, eb.Block, eb.Forced)
			rec := SealBlockRecord{
				Index:         len(result.Blocks),
				Forced:        eb.Forced,
				TxCount:       len(eb.Packed.Txs),
				BlockGasLimit: eb.Packed.GasLimit,
				Workers:       constraints.Workers,
				ReceiptGas:    eb.Block.GasUsed(),
				PendingAfter:  builder.pending.len(),
				Packed:        eb.Packed,
			}
			for _, pt := range eb.Packed.Txs {
				rec.SchedGas += pt.Candidate.Metadata.EffectiveGas(pt.Candidate.Tx.Gas())
			}
			capacity := eb.Packed.GasLimit * constraints.Workers
			if capacity > 0 {
				rec.Util = float64(rec.ReceiptGas) / float64(capacity)
			}
			for _, end := range eb.Packed.QueueGasUsed {
				rec.SumMaxEnd += end
				if end < eb.Packed.GasLimit {
					free := eb.Packed.GasLimit - end
					rec.TopFreeSum += free
					if free > rec.TopFreeMax {
						rec.TopFreeMax = free
					}
				}
			}
			consumeEvents(&rec, !eb.Forced)
			result.Blocks = append(result.Blocks, rec)
		}
	}

	firstBatch := true
	var curBatchHeight uint64
	batchIndex := 0
	endBatch := func() error {
		emitted, err := builder.EndTxnBatch(curBatchHeight)
		if err != nil {
			return err
		}
		observe(emitted)
		result.Batches = append(result.Batches, SealBatchRecord{
			BatchIndex: batchIndex,
			Height:     curBatchHeight,
			PendingLen: builder.pending.len(),
		})
		batchIndex++
		return nil
	}
	for i := range events {
		ev := events[i]
		if ev.Batch != nil {
			if !firstBatch {
				if err := endBatch(); err != nil {
					return result, err
				}
			}
			firstBatch = false
			curBatchHeight = ev.Batch.Height
			summaryBuilder.ObserveSourceBlock(ev.Batch.SourceTxs, ev.Batch.SourceGas)
			continue
		}
		rec := ev.Candidate
		oc := candidates[rec.Sequence]
		emitted, err := builder.ProcessTx(oc.tx, rec.BatchID, rec.Sequence)
		if err != nil {
			return result, err
		}
		observe(emitted)
	}
	if !firstBatch {
		if err := endBatch(); err != nil {
			return result, err
		}
	}
	emitted, err := builder.Finish()
	if err != nil {
		return result, err
	}
	observe(emitted)

	result.Summary = summaryBuilder.Summary()
	return result, nil
}
