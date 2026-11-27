// Command sealprobe replays a captured candidate stream with the seal
// instrumentation (see seal_analysis.go) and reports why blocks were sealed:
// the no-fit candidate that triggered each natural seal, the frontier geometry
// at seal time, deferral traffic, and the pending backlog over batches. It is
// the measurement tool for the cross-worker premature-seal investigation.
package main

import (
	"encoding/csv"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/ava-labs/avalanchego/tests/repack"
)

func main() {
	var (
		captureArg   string
		policiesArg  string
		workersArg   string
		gasLimitArg  uint64
		lookahead    uint
		outPrefix    string
		pendingOrder string
		emissionArg  string
		detailBlock  int
		detailMinGap uint64
	)
	flag.StringVar(&captureArg, "capture", "", "captured candidate stream (required)")
	flag.StringVar(&policiesArg, "policies", "cross_worker", "comma-separated policy names")
	flag.StringVar(&workersArg, "workers", "12", "comma-separated worker counts")
	flag.Uint64Var(&gasLimitArg, "gas-limit", 20_000_000, "per-worker gas limit")
	flag.UintVar(&lookahead, "lookahead-batches", 1000, "maximum number of source blocks a transaction may wait before the builder seals it into a block (with -emission maxage-all, 1 = seal every source block)")
	flag.StringVar(&outPrefix, "out-prefix", "", "optional path prefix for per-run CSVs (<prefix>-<policy>-<W>-{blocks,batches}.csv)")
	flag.StringVar(&pendingOrder, "pending-order", "fifo", "deferred retry order: fifo or gasdesc")
	flag.StringVar(&emissionArg, "emission", "maxage", "boundary emission strategy: maxage (force-emit only deferred transactions that have waited -lookahead-batches source blocks; the open block itself never ages), maxage-all (open-block transactions age too), or lookahead (the original barrier: force-drain everything every -lookahead-batches source blocks)")
	flag.IntVar(&detailBlock, "detail-block", -1, "dump per-worker occupancy for this emitted block index (-1 disables)")
	flag.Uint64Var(&detailMinGap, "detail-min-gap", 1_000_000, "only list interior gaps at least this large in the detail dump")
	flag.Parse()
	if captureArg == "" {
		fmt.Fprintln(os.Stderr, "-capture is required")
		os.Exit(1)
	}
	order := repack.PendingFIFO
	if pendingOrder == "gasdesc" {
		order = repack.PendingGasDesc
	}
	emission, err := repack.ParseEmissionMode(emissionArg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	events, err := repack.ReadCaptureStream(captureArg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "read capture:", err)
		os.Exit(1)
	}
	var startHeight uint64 = 1
	for i := range events {
		if events[i].Batch != nil {
			startHeight = events[i].Batch.Height
			break
		}
	}

	for _, pname := range splitNonEmpty(policiesArg) {
		for _, ws := range splitNonEmpty(workersArg) {
			w, err := strconv.ParseUint(ws, 10, 64)
			if err != nil {
				fmt.Fprintln(os.Stderr, "bad worker count:", ws)
				os.Exit(1)
			}
			constraints, err := repack.NormalizeConstraints(repack.Constraints{
				Workers:          w,
				GasLimit:         gasLimitArg,
				LookaheadBatches: lookahead,
			})
			if err != nil {
				fmt.Fprintln(os.Stderr, "constraints:", err)
				os.Exit(1)
			}
			policy, err := repack.NewPolicyByName(pname, constraints)
			if err != nil {
				fmt.Fprintln(os.Stderr, "policy:", err)
				os.Exit(1)
			}
			res, err := repack.ReplaySealProbe(events, policy, constraints, startHeight, repack.ReplayOptions{PendingOrder: order, Emission: emission})
			if err != nil {
				fmt.Fprintf(os.Stderr, "replay %s W=%d: %v\n", pname, w, err)
				os.Exit(1)
			}
			report(pname, w, res)
			if detailBlock >= 0 && detailBlock < len(res.Blocks) {
				dumpBlockDetail(res.Blocks[detailBlock], detailMinGap)
			}
			if outPrefix != "" {
				base := fmt.Sprintf("%s-%s-%d", outPrefix, pname, w)
				if err := writeBlocksCSV(base+"-blocks.csv", res.Blocks); err != nil {
					fmt.Fprintln(os.Stderr, "write blocks csv:", err)
					os.Exit(1)
				}
				if err := writeBatchesCSV(base+"-batches.csv", res.Batches); err != nil {
					fmt.Fprintln(os.Stderr, "write batches csv:", err)
					os.Exit(1)
				}
			}
		}
	}
}

func report(pname string, w uint64, res repack.SealProbeResult) {
	var natural, forced []repack.SealBlockRecord
	for _, b := range res.Blocks {
		if b.Forced {
			forced = append(forced, b)
		} else {
			natural = append(natural, b)
		}
	}
	fmt.Printf("\n=== %s W=%d: %d blocks (%d natural / %d forced), util=%.4f\n",
		pname, w, len(res.Blocks), len(natural), len(forced), res.Summary.AveragePackedUtilization)

	meanUtil := func(bs []repack.SealBlockRecord) float64 {
		if len(bs) == 0 {
			return 0
		}
		s := 0.0
		for _, b := range bs {
			s += b.Util
		}
		return s / float64(len(bs))
	}
	fmt.Printf("  natural meanUtil=%.4f  forced meanUtil=%.4f\n", meanUtil(natural), meanUtil(forced))

	// Seal anatomy over natural blocks that carry a seal event.
	var sealLimits, topFrees []float64
	sealReason := map[string]int{}
	floorConstrained := 0
	fullBeforeSum := 0
	withSeal := 0
	for _, b := range natural {
		if !b.HasSeal {
			continue
		}
		withSeal++
		sealLimits = append(sealLimits, float64(b.SealGasLimit))
		topFrees = append(topFrees, float64(b.TopFreeSum))
		sealReason[b.SealReason]++
		fullBeforeSum += b.SealFullBefore
		if b.SealExecFloor > 0 {
			floorConstrained++
		}
	}
	if withSeal > 0 {
		sort.Float64s(sealLimits)
		sort.Float64s(topFrees)
		pct := func(a []float64, p float64) float64 { return a[int(p*float64(len(a)-1))] }
		fmt.Printf("  seals: %d/%d natural blocks annotated; reasons=%v; sealer execFloor>0: %d (%.1f%%); mean queues-full-before-sealer=%.2f/%d\n",
			withSeal, len(natural), sealReason, floorConstrained, 100*float64(floorConstrained)/float64(withSeal), float64(fullBeforeSum)/float64(withSeal), w)
		fmt.Printf("  sealer gasLimit: p10=%.0f p50=%.0f p90=%.0f max=%.0f\n",
			pct(sealLimits, 0.10), pct(sealLimits, 0.50), pct(sealLimits, 0.90), sealLimits[len(sealLimits)-1])
		fmt.Printf("  top-free gas at seal (sum over workers): p10=%.0f p50=%.0f p90=%.0f (capacity=%d)\n",
			pct(topFrees, 0.10), pct(topFrees, 0.50), pct(topFrees, 0.90), res.Blocks[0].BlockGasLimit*w)
	}

	// Deferral traffic.
	var deferEvents, deferDistinct, nfExec, nfVal, strand int
	for _, b := range res.Blocks {
		deferEvents += b.DeferEvents
		deferDistinct += b.DeferDistinct
		nfExec += b.DeferNoFitExec
		nfVal += b.DeferNoFitVal
		strand += b.DeferStrand
	}
	fmt.Printf("  defer events=%d (distinct-per-block sum=%d) nofit-exec=%d nofit-val=%d strand=%d\n",
		deferEvents, deferDistinct, nfExec, nfVal, strand)

	// Pending backlog trajectory.
	if len(res.Batches) > 0 {
		maxPending, sumPending := 0, 0
		for _, b := range res.Batches {
			if b.PendingLen > maxPending {
				maxPending = b.PendingLen
			}
			sumPending += b.PendingLen
		}
		last := res.Batches[len(res.Batches)-1]
		fmt.Printf("  pending: mean=%.1f max=%d lastBoundary=%d (batches=%d)\n",
			float64(sumPending)/float64(len(res.Batches)), maxPending, last.PendingLen, len(res.Batches))
	}
}

// dumpBlockDetail reconstructs the per-worker occupancy of one emitted block
// from its packed placements and prints the free regions the seal decision saw:
// merged task intervals, interior gaps >= minGap, and (for natural blocks) each
// worker's fit verdict for the sealing candidate's execution task.
func dumpBlockDetail(rec repack.SealBlockRecord, minGap uint64) {
	if rec.Packed == nil {
		fmt.Printf("\n-- block %d: no packed block retained\n", rec.Index)
		return
	}
	workers := int(rec.Workers)
	// The sealing candidate's execution task takes its clock gas on a worker's
	// clock; what it defers counts against the worker's gas limit instead.
	sealClockGas := rec.SealSchedGas - min(rec.SealDeferredGas, rec.SealSchedGas)
	occ := make([][]span, workers)
	for _, pt := range rec.Packed.Txs {
		e, v := pt.Execute, pt.Validate
		occ[e.WorkerID] = append(occ[e.WorkerID], span{e.StartGas, e.EndGas})
		occ[v.WorkerID] = append(occ[v.WorkerID], span{v.StartGas, v.EndGas})
	}
	fmt.Printf("\n-- block %d detail: forced=%v txs=%d util=%.4f perWorkerLimit=%d capacity=%d\n",
		rec.Index, rec.Forced, rec.TxCount, rec.Util, rec.BlockGasLimit, rec.BlockGasLimit*rec.Workers)
	if rec.HasSeal {
		fmt.Printf("   sealer: seq=%d gasLimit=%d schedGas=%d deferredGas=%d execFloor=%d queuesFullBefore=%d\n",
			rec.SealSeq, rec.SealGasLimit, rec.SealSchedGas, rec.SealDeferredGas, rec.SealExecFloor, rec.SealFullBefore)
		fmt.Printf("   sealer needs: contiguous free >= %d (schedGas less deferredGas) at a position p with p + deferred before p + %d <= %d,\n"+
			"                 and %d more of the worker's gas limit for the gas it defers\n",
			sealClockGas, rec.SealGasLimit, rec.SealQueueGasLimit, rec.SealDeferredGas)
	}
	var totInterior, totTop uint64
	for wid := 0; wid < workers; wid++ {
		spans := occ[wid]
		sort.Slice(spans, func(i, j int) bool { return spans[i].start < spans[j].start })
		// Merge adjacent/overlapping spans (V tasks abut E tasks constantly).
		var merged []span
		for _, s := range spans {
			if n := len(merged); n > 0 && s.start <= merged[n-1].end {
				if s.end > merged[n-1].end {
					merged[n-1].end = s.end
				}
				continue
			}
			merged = append(merged, s)
		}
		var maxEnd, used, interior, largest uint64
		var gaps []span
		var prev uint64
		for _, s := range merged {
			if s.start > prev {
				g := s.start - prev
				interior += g
				if g > largest {
					largest = g
				}
				if g >= minGap {
					gaps = append(gaps, span{prev, s.start})
				}
			}
			used += s.end - s.start
			prev = s.end
			maxEnd = s.end
		}
		// What is free above the worker's frontier is its gas limit less the clock
		// span and less the gas deferred on the worker.
		var deferred uint64
		if wid < len(rec.Packed.QueueDeferredGas) {
			deferred = rec.Packed.QueueDeferredGas[wid]
		}
		var top uint64
		if maxEnd+deferred < rec.BlockGasLimit {
			top = rec.BlockGasLimit - maxEnd - deferred
		}
		totInterior += interior
		totTop += top
		fmt.Printf("   w%-2d frontier=%-9d used=%-9d deferred=%-9d interiorGaps=%-9d largestGap=%-9d topFree=%-8d",
			wid, maxEnd, used, deferred, interior, largest, top)
		if rec.HasSeal {
			// The verdict is the policy's own gap search for the sealer on this
			// worker, with the sealer's conflict floor ignored. The region
			// printed with it is a hint at why: the widest free stretch of
			// clock that starts where the sealer's gas limit still fits below
			// its queue gas limit, counting all of the gas deferred on the worker, and what the
			// sealer defers itself, as charged before it starts.
			budgetCeil := int64(rec.SealQueueGasLimit) - int64(deferred) - int64(rec.SealDeferredGas) - int64(rec.SealGasLimit)
			usable := largestGapBelow(merged, uint64(max64(budgetCeil, 0)), uint64(max64(int64(rec.SealQueueGasLimit)-int64(deferred)-int64(rec.SealDeferredGas), 0)))
			fits := wid < len(rec.SealExecFits) && rec.SealExecFits[wid]
			fmt.Printf("  sealerFits=%v (largest usable region below p=%d is %d)", fits, max64(budgetCeil, 0), usable)
		}
		fmt.Println()
		for _, g := range gaps {
			fmt.Printf("        gap [%d, %d) width=%d\n", g.start, g.end, g.end-g.start)
		}
	}
	fmt.Printf("   total: interiorGaps=%d (%.1f%% of capacity) topFree=%d (%.1f%%)\n",
		totInterior, 100*float64(totInterior)/float64(rec.BlockGasLimit*rec.Workers),
		totTop, 100*float64(totTop)/float64(rec.BlockGasLimit*rec.Workers))
}

// span is a half-open occupied or free gas interval [start, end).
type span struct{ start, end uint64 }

// largestGapBelow returns the widest free region [p, q) with p <= startCeil,
// scanning the merged occupancy up to queueGasLimit. A region straddling
// startCeil still counts (the reservation may start at or below the ceiling).
func largestGapBelow(merged []span, startCeil, queueGasLimit uint64) uint64 {
	var best, prev uint64
	consider := func(gapStart, gapEnd uint64) {
		if gapStart > startCeil {
			return
		}
		if w := gapEnd - gapStart; w > best {
			best = w
		}
	}
	for _, s := range merged {
		if s.start > prev {
			consider(prev, s.start)
		}
		if s.end > prev {
			prev = s.end
		}
	}
	if queueGasLimit > prev {
		consider(prev, queueGasLimit)
	}
	return best
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func writeBlocksCSV(path string, blocks []repack.SealBlockRecord) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	defer w.Flush()
	if err := w.Write([]string{
		"index", "forced", "tx_count", "sched_gas", "receipt_gas", "block_gas_limit", "workers", "util",
		"sum_maxend", "topfree_max", "topfree_sum",
		"has_seal", "seal_seq", "seal_gas_limit", "seal_sched_gas", "seal_exec_floor", "seal_val_floor",
		"seal_full_before", "seal_reason",
		"defer_events", "defer_distinct", "defer_nofit_exec", "defer_nofit_val", "defer_order", "defer_gap",
		"defer_oversized", "max_defer_gas_limit", "pending_after", "seal_deferred_gas", "defer_strand",
	}); err != nil {
		return err
	}
	b2i := func(b bool) string {
		if b {
			return "1"
		}
		return "0"
	}
	for _, b := range blocks {
		if err := w.Write([]string{
			strconv.Itoa(b.Index), b2i(b.Forced), strconv.Itoa(b.TxCount),
			strconv.FormatUint(b.SchedGas, 10), strconv.FormatUint(b.ReceiptGas, 10),
			strconv.FormatUint(b.BlockGasLimit, 10), strconv.FormatUint(b.Workers, 10),
			strconv.FormatFloat(b.Util, 'f', 4, 64),
			strconv.FormatUint(b.SumMaxEnd, 10), strconv.FormatUint(b.TopFreeMax, 10), strconv.FormatUint(b.TopFreeSum, 10),
			b2i(b.HasSeal), strconv.FormatUint(b.SealSeq, 10), strconv.FormatUint(b.SealGasLimit, 10),
			strconv.FormatUint(b.SealSchedGas, 10), strconv.FormatUint(b.SealExecFloor, 10),
			strconv.FormatUint(b.SealValFloor, 10), strconv.Itoa(b.SealFullBefore), b.SealReason,
			strconv.Itoa(b.DeferEvents), strconv.Itoa(b.DeferDistinct), strconv.Itoa(b.DeferNoFitExec),
			strconv.Itoa(b.DeferNoFitVal), strconv.Itoa(b.DeferOrder), strconv.Itoa(b.DeferGap),
			strconv.Itoa(b.DeferOversized), strconv.FormatUint(b.MaxDeferGasLimit, 10), strconv.Itoa(b.PendingAfter),
			strconv.FormatUint(b.SealDeferredGas, 10), strconv.Itoa(b.DeferStrand),
		}); err != nil {
			return err
		}
	}
	return nil
}

func writeBatchesCSV(path string, batches []repack.SealBatchRecord) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	defer w.Flush()
	if err := w.Write([]string{"batch_index", "height", "pending_len"}); err != nil {
		return err
	}
	for _, b := range batches {
		if err := w.Write([]string{
			strconv.Itoa(b.BatchIndex), strconv.FormatUint(b.Height, 10), strconv.Itoa(b.PendingLen),
		}); err != nil {
			return err
		}
	}
	return nil
}

func splitNonEmpty(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
