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

	// Frontier geometry at emission, from PackedBlock.QueueGasUsed and
	// QueueDeferredGas. A worker's gas limit is used by its clock span and by the
	// gas deferred on it, so what is free above its frontier is the limit less
	// both.
	SumMaxEnd  uint64 // Σ_w maxEnd(w): committed span including interior gaps
	TopFreeMax uint64 // max_w (BlockGasLimit - maxEnd(w) - deferred(w)): the largest top slab left
	TopFreeSum uint64 // Σ_w (BlockGasLimit - maxEnd(w) - deferred(w)): total unreachable-by-seal top space

	// Natural seals only (Forced=false, cross-worker policies): the candidate
	// whose no-fit sealed the block. Zero-valued for forced blocks and for
	// policies without the debug hook.
	SealSeq         uint64
	SealGasLimit    uint64
	SealSchedGas    uint64
	SealDeferredGas uint64 // the part of SealSchedGas that takes no room on a worker's clock
	SealExecFloor   uint64
	SealValFloor    uint64
	SealFullBefore  int // queues already marked full before the sealer's own marking pass
	// SealQueueGasLimit is the queue gas limit the sealer was tried against
	// (the constraints' gas limit, or wider for an oversized singleton).
	SealQueueGasLimit uint64
	// SealExecFits says, per worker, whether the sealer's execution task has a
	// place on the worker's clock in this block when the sealer's conflict
	// floor is ignored. It is the policy's own gap search from gas 0, so it
	// applies the worker's gas limit, deferred gas included, as the policy does.
	SealExecFits []bool
	SealReason   string // CWReasonNoFitExec / CWReasonNoFitVal / CWReasonStrand
	HasSeal      bool

	// Deferral traffic attributed to this block: the deferrals the policy
	// raised while this block was the one under construction.
	DeferEvents      int // total defer events incl. pending re-offers
	DeferDistinct    int // distinct sequences deferred
	DeferNoFitExec   int
	DeferNoFitVal    int
	DeferOrder       int
	DeferGap         int
	DeferOversized   int
	DeferStrand      int
	MaxDeferGasLimit uint64

	// PendingAfter is the builder's pending-queue length right after this block
	// was emitted (deferred backlog carried forward).
	PendingAfter int

	// Packed retains the emitted packed block (placements included) so callers
	// can reconstruct per-worker occupancy; not serialized to CSV.
	Packed *PackedBlock
}

// heightEvent is a debug event with the height of the block that was under
// construction when the policy raised it.
type heightEvent struct {
	CrossWorkerDebugEvent
	height uint64
}

// sealEventCut returns how many of the buffered debug events belong to the
// emitted block at the given height: those raised while it was under
// construction. One builder call can emit several blocks, and events raised
// against the later ones are already buffered when the first is recorded.
func sealEventCut(events []heightEvent, height uint64) int {
	for i := range events {
		if events[i].height > height {
			return i
		}
	}
	return len(events)
}

// sealExecFits runs the policy's execution gap search for the sealing candidate
// on each worker of the block it sealed, from gas 0. See
// SealBlockRecord.SealExecFits.
func sealExecFits(packed *PackedBlock, workers int, rec *SealBlockRecord) []bool {
	block := newCrossBlockState(workers, packed.GasLimit)
	for _, tx := range packed.Txs {
		e, v := tx.Execute, tx.Validate
		if e.WorkerID >= workers || v.WorkerID >= workers {
			return nil
		}
		block.queues[e.WorkerID].insertTask(queueEntry{
			startGas:    e.StartGas,
			endGas:      e.EndGas,
			txGasLimit:  tx.Candidate.Tx.Gas(),
			deferredGas: tx.Candidate.Metadata.EffectiveDeferredGas(),
		})
		block.queues[v.WorkerID].insertTask(queueEntry{startGas: v.StartGas, endGas: v.EndGas})
	}
	deferredGas := min(rec.SealDeferredGas, rec.SealSchedGas)
	req := execRequest{txGasLimit: rec.SealGasLimit, clockGas: rec.SealSchedGas - deferredGas, deferredGas: deferredGas}
	fits := make([]bool, workers)
	for w := range fits {
		_, _, fits[w] = block.findGap(w, 0, req, rec.SealQueueGasLimit)
	}
	return fits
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
	candidates := offlineCandidates(events)
	assembler := newOfflineAssembler(candidates, startHeight)
	builder := NewTxnBatchBuilder(policy, assembler, constraints.LookaheadBatches)
	builder.SetPendingOrder(opts.PendingOrder)
	if err := builder.SetEmissionMode(opts.Emission); err != nil {
		return SealProbeResult{}, err
	}
	summaryBuilder := NewSummaryBuilder(policy.Name(), constraints)

	// Debug events not yet consumed by an emitted block's record, each with
	// the height of the block it was raised against.
	var pendingEvents []heightEvent
	if cw, ok := policy.(*CrossWorkerTunablePolicy); ok {
		cw.SetDebugHook(func(ev CrossWorkerDebugEvent) {
			pendingEvents = append(pendingEvents, heightEvent{CrossWorkerDebugEvent: ev, height: assembler.CurrentBlockHeight()})
		})
	}

	var result SealProbeResult

	// consumeEvents folds the buffered debug events that belong to the block
	// at the given height (sealEventCut) into its record.
	consumeEvents := func(rec *SealBlockRecord, height uint64) {
		cut := sealEventCut(pendingEvents, height)
		distinct := make(map[uint64]struct{})
		for _, ev := range pendingEvents[:cut] {
			switch ev.Kind {
			case CWDebugSeal:
				rec.HasSeal = true
				rec.SealSeq = ev.Seq
				rec.SealGasLimit = ev.TxGasLimit
				rec.SealSchedGas = ev.SchedGas
				rec.SealDeferredGas = ev.DeferredGas
				rec.SealExecFloor = ev.ExecFloor
				rec.SealValFloor = ev.ValidateFloor
				rec.SealFullBefore = ev.FullBefore
				rec.SealQueueGasLimit = ev.QueueGasLimit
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
				case CWReasonStrand:
					rec.DeferStrand++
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
			for w, end := range eb.Packed.QueueGasUsed {
				rec.SumMaxEnd += end
				if w < len(eb.Packed.QueueDeferredGas) {
					end += eb.Packed.QueueDeferredGas[w]
				}
				if end < eb.Packed.GasLimit {
					free := eb.Packed.GasLimit - end
					rec.TopFreeSum += free
					if free > rec.TopFreeMax {
						rec.TopFreeMax = free
					}
				}
			}
			consumeEvents(&rec, eb.Block.NumberU64())
			if rec.HasSeal {
				rec.SealExecFits = sealExecFits(eb.Packed, int(constraints.Workers), &rec)
			}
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
		oc := candidates[offlineCandidateKey(rec)]
		emitted, err := builder.ProcessTx(oc.tx, rec.BatchID, rec.Index)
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
