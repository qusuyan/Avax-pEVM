package main

// ibp_explore replays a captured candidate stream against a set of policies and
// worker counts, reporting both inherent parallelism (IBP, grouping quality) and
// achieved schedule speedup (scheduling quality), plus the IBP trend over emission
// order. It is the what-if driver for the packing design-space investigation.
//
// Fair-grouping note: a block's grouping depends on its TOTAL gas capacity. A
// W-worker cross-worker block has capacity W*gasLimit; to compare against it, a
// single-worker policy (sequential_fill, very_bad) is given gasLimit*W so both
// blocks hold the same total gas. -match-capacity (default on) does this.

import (
	"encoding/csv"
	"flag"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/ava-labs/avalanchego/tests/repack"
)

func main() {
	var (
		captureArg    string
		policiesArg   string
		workersArg    string
		gasLimitArg   uint64
		lookahead     uint
		perBlockCSV   string
		aggCSV        string
		pendingOrder  string
		emissionArg   string
		matchCap      bool
		dropWriteOnly float64
		foldComm      bool
		orderCheck    bool
	)
	flag.StringVar(&captureArg, "capture", "", "path to captured candidate stream (required)")
	flag.StringVar(&policiesArg, "policies", "sequential_fill,cross_worker,cw_fill21k", "comma-separated policy names")
	flag.StringVar(&workersArg, "workers", "2,4,8", "comma-separated worker counts")
	flag.Uint64Var(&gasLimitArg, "gas-limit", 20000000, "per-worker gas limit")
	flag.UintVar(&lookahead, "lookahead-batches", 1000, "maximum number of source blocks a transaction may wait before the builder seals it into a block (with -emission maxage-all, 1 = seal every source block)")
	flag.StringVar(&perBlockCSV, "per-block-csv", "", "optional path prefix to dump per-block metrics (one file per policy/W)")
	flag.StringVar(&aggCSV, "agg-csv", "", "optional path to write aggregate rows")
	flag.StringVar(&pendingOrder, "pending-order", "fifo", "deferred retry order: fifo or gasdesc")
	flag.StringVar(&emissionArg, "emission", "maxage", "boundary emission strategy: maxage (force-emit only deferred transactions that have waited -lookahead-batches source blocks; the open block itself never ages), maxage-all (open-block transactions age too), or lookahead (the original barrier: force-drain everything every -lookahead-batches source blocks)")
	flag.BoolVar(&matchCap, "match-capacity", true, "scale single-worker policies' gas by W so total block capacity matches")
	flag.Float64Var(&dropWriteOnly, "drop-write-only", 0, "model commutative balance deltas: drop write-only keys with write-coverage >= this fraction (0=off, 0.99=coinbase only, 0.0001=all write-only)")
	flag.BoolVar(&foldComm, "fold-commutative", false, "OLD behavior: treat commutative balance deltas as conflicting writes (fold CommWriteSet into WriteSet)")
	flag.BoolVar(&orderCheck, "order-check", false, "report execution-vs-commit order analysis (V-monotone sanity + inversion frequency) instead of the IBP table")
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
	opts := repack.ReplayOptions{PendingOrder: order, Emission: emission}

	events, err := repack.ReadCaptureStream(captureArg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "read capture:", err)
		os.Exit(1)
	}
	var startHeight uint64 = 1
	var numCand int
	for i := range events {
		if events[i].Batch != nil && startHeight == 1 {
			startHeight = events[i].Batch.Height
		}
		if events[i].Candidate != nil {
			numCand++
		}
	}
	fmt.Fprintf(os.Stderr, "loaded %d events (%d candidates), startHeight=%d\n", len(events), numCand, startHeight)

	policies := splitNonEmpty(policiesArg)
	workers := splitNonEmpty(workersArg)

	var aggRows [][]string
	aggRows = append(aggRows, []string{"policy", "workers", "total_cap", "blocks", "ptxs", "util",
		"avg_ibp", "agg_ibp", "avg_ibp_gas", "agg_ibp_gas", "avg_speedup", "ibp_q1", "ibp_q5", "ibp_slope_per_kblk"})

	if orderCheck {
		// vMonoBad = blocks NOT in commit order (should be 0). invFrac = mean
		// fraction of tx pairs whose execution order is reversed vs commit order.
		// adjInvFrac = mean fraction of adjacent commit pairs that execute reversed.
		fmt.Printf("%-22s %3s %9s %10s %10s %12s %10s\n",
			"policy", "W", "blocks", "vMono_bad", "avgInv%", "avgAdjInv%", "maxInv%")
	} else {
		fmt.Printf("%-22s %3s %9s %8s %8s %9s %7s %16s %16s\n",
			"policy", "W", "blocks", "util", "aggIBPg", "aggSpdup", "fwd%", "util(nat/fwd)", "ibpG(nat/fwd)")
	}

	for _, pname := range policies {
		for _, ws := range workers {
			w, err := strconv.ParseUint(ws, 10, 64)
			if err != nil {
				fmt.Fprintln(os.Stderr, "bad worker count:", ws)
				os.Exit(1)
			}
			gas := gasLimitArg
			// Build once to discover whether the policy is single-worker, then (if
			// matching capacity) scale its gas so total capacity = W*gasLimit.
			probe, err := repack.NewPolicyByName(pname, mustConstraints(w, gas, lookahead))
			if err != nil {
				fmt.Fprintln(os.Stderr, "policy:", err)
				os.Exit(1)
			}
			effWorkers := w
			if matchCap && probe.NumWorkers() == 1 && w > 1 {
				gas = gasLimitArg * w
				effWorkers = 1
			}
			constraints := mustConstraints(effWorkers, gas, lookahead)
			policy, err := repack.NewPolicyByName(pname, constraints)
			if err != nil {
				fmt.Fprintln(os.Stderr, "policy:", err)
				os.Exit(1)
			}
			mets, summary, err := repack.ReplayCaptureBlockMetrics(events, policy, constraints, startHeight, opts, dropWriteOnly, foldComm)
			if err != nil {
				fmt.Fprintln(os.Stderr, "replay:", err)
				os.Exit(1)
			}
			a := aggregate(mets)
			totalCap := gas * effWorkers
			if orderCheck {
				fmt.Printf("%-22s %3s %9d %10d %9.2f%% %11.2f%% %9.2f%%\n",
					pname, ws, summary.PackedBlockCount, a.vMonoBad,
					100*a.avgInvFrac, 100*a.avgAdjInvFrac, 100*a.maxInv)
			} else {
				fmt.Printf("%-22s %3s %9d %8.4f %8.2f %9.3f %6.1f%% %7.2f/%-7.2f %7.2f/%-7.2f\n",
					pname, ws, summary.PackedBlockCount, summary.AveragePackedUtilization,
					a.aggIBPGas, a.aggSpeedup, 100*a.forcedFrac, a.natUtil, a.fwdUtil, a.natIBPGas, a.fwdIBPGas)
			}
			aggRows = append(aggRows, []string{
				pname, ws, strconv.FormatUint(totalCap, 10),
				strconv.Itoa(summary.PackedBlockCount), strconv.Itoa(summary.PackedTxCount),
				f(summary.AveragePackedUtilization), f(a.avgIBP), f(a.aggIBP), f(a.avgIBPGas), f(a.aggIBPGas),
				f(a.avgSpeedup), f(a.ibpQ1), f(a.ibpQ5), f(a.ibpSlopePerK),
			})
			if perBlockCSV != "" {
				dumpPerBlock(fmt.Sprintf("%s_%s_w%s.csv", perBlockCSV, pname, ws), mets)
			}
		}
	}

	if aggCSV != "" {
		writeCSV(aggCSV, aggRows)
		fmt.Fprintln(os.Stderr, "wrote", aggCSV)
	}
}

type agg struct {
	avgIBP, aggIBP, avgIBPGas, aggIBPGas, avgSpeedup, aggSpeedup float64
	fill, balance                                                float64 // gasLimitSpan/gasLimit ; worksum/(W*makespan)
	ibpQ1, ibpQ5, ibpSlopePerK                                   float64
	// Emission split: forcedFrac is the fraction of blocks the builder force-sealed
	// at a boundary flush or at Finish (vs sealed naturally on fill). natUtil/fwdUtil
	// and natIBPGas/fwdIBPGas are the mean util / gas-IBP of each class, so the
	// under-fill of forced blocks is visible directly.
	forcedFrac                             float64
	natUtil, fwdUtil, natIBPGas, fwdIBPGas float64
	// execution-vs-commit order analysis
	vMonoBad                          int     // blocks not in commit order (should be 0)
	avgInvFrac, avgAdjInvFrac, maxInv float64 // mean / max inversion fractions
}

func aggregate(mets []repack.BlockMetric) agg {
	if len(mets) == 0 {
		return agg{}
	}
	var sumIBP, sumIBPGas, sumSpeedup, sumFill, sumBalance float64
	var sumTx, sumChain int
	var sumExecGas, sumClockGas, sumGasChain, sumMakespan uint64
	var nMulti float64
	for _, m := range mets {
		sumIBP += m.IBP
		sumIBPGas += m.IBPGas
		sumSpeedup += m.Speedup
		sumTx += m.TxCount
		sumChain += m.LongestChain
		sumExecGas += m.ExecGas
		sumClockGas += m.ClockGas
		sumGasChain += m.LongestGasChain
		sumMakespan += m.Makespan
		// fill = how much of its gas limit the fullest worker uses at emit (its clock plus
		// the gas deferred on it); balance = how evenly loaded the workers'
		// clocks are. Only defined for multi-worker schedules.
		if m.Makespan > 0 && m.GasLimit > 0 && m.Workers > 0 {
			sumFill += float64(m.GasLimitSpan) / float64(m.GasLimit)
			sumBalance += float64(m.WorkSum) / (float64(m.Workers) * float64(m.Makespan))
			nMulti++
		}
	}
	n := float64(len(mets))
	a := agg{
		avgIBP:     sumIBP / n,
		avgIBPGas:  sumIBPGas / n,
		avgSpeedup: sumSpeedup / n,
	}
	if nMulti > 0 {
		a.fill = sumFill / nMulti
		a.balance = sumBalance / nMulti
	}
	// Natural vs forced emission split.
	var nFwd, nNat int
	var fwdUtilSum, natUtilSum, fwdIBPgSum, natIBPgSum float64
	for _, m := range mets {
		if m.Forced {
			nFwd++
			fwdUtilSum += m.Util
			fwdIBPgSum += m.IBPGas
		} else {
			nNat++
			natUtilSum += m.Util
			natIBPgSum += m.IBPGas
		}
	}
	a.forcedFrac = float64(nFwd) / n
	if nNat > 0 {
		a.natUtil = natUtilSum / float64(nNat)
		a.natIBPGas = natIBPgSum / float64(nNat)
	}
	if nFwd > 0 {
		a.fwdUtil = fwdUtilSum / float64(nFwd)
		a.fwdIBPGas = fwdIBPgSum / float64(nFwd)
	}
	// execution-vs-commit order: only blocks with >=2 txs contribute a fraction.
	var invSum, adjSum float64
	var nOrder float64
	for _, m := range mets {
		if !m.VMonotone {
			a.vMonoBad++
		}
		if m.TxCount < 2 {
			continue
		}
		pairs := float64(m.TxCount) * float64(m.TxCount-1) / 2
		invFrac := float64(m.ExecCommitInversions) / pairs
		adjFrac := float64(m.AdjExecCommitInversions) / float64(m.TxCount-1)
		invSum += invFrac
		adjSum += adjFrac
		if invFrac > a.maxInv {
			a.maxInv = invFrac
		}
		nOrder++
	}
	if nOrder > 0 {
		a.avgInvFrac = invSum / nOrder
		a.avgAdjInvFrac = adjSum / nOrder
	}
	if sumChain > 0 {
		a.aggIBP = float64(sumTx) / float64(sumChain)
	}
	if sumGasChain > 0 {
		a.aggIBPGas = float64(sumExecGas) / float64(sumGasChain)
	}
	// Aggregate achieved speedup = total work / total parallel gas-time (sum of
	// per-block makespans), both on the workers' clocks as in
	// BlockMetric.Speedup. 0 for single-lane policies (makespan 0).
	if sumMakespan > 0 {
		a.aggSpeedup = float64(sumClockGas) / float64(sumMakespan)
	}
	// Trend over emission order: mean IBP of the first vs last quintile, plus an
	// OLS slope of IBP per 1000 blocks (negative => IBP declines as more blocks
	// are emitted).
	q := len(mets) / 5
	if q == 0 {
		q = 1
	}
	a.ibpQ1 = meanIBP(mets[:q])
	a.ibpQ5 = meanIBP(mets[len(mets)-q:])
	a.ibpSlopePerK = 1000 * olsSlope(mets)
	return a
}

func meanIBP(mets []repack.BlockMetric) float64 {
	if len(mets) == 0 {
		return 0
	}
	var s float64
	for _, m := range mets {
		s += m.IBP
	}
	return s / float64(len(mets))
}

// olsSlope returns the least-squares slope of IBP vs block index.
func olsSlope(mets []repack.BlockMetric) float64 {
	n := float64(len(mets))
	if n < 2 {
		return 0
	}
	var sx, sy, sxy, sxx float64
	for _, m := range mets {
		x := float64(m.Index)
		y := m.IBP
		sx += x
		sy += y
		sxy += x * y
		sxx += x * x
	}
	denom := n*sxx - sx*sx
	if denom == 0 {
		return 0
	}
	return (n*sxy - sx*sy) / denom
}

func dumpPerBlock(path string, mets []repack.BlockMetric) {
	rows := [][]string{{"index", "tx_count", "longest_chain", "ibp", "ibp_gas", "exec_gas", "gas_used", "capacity", "util", "makespan", "speedup", "forced", "clock_gas", "deferred_gas", "gas_limit_span"}}
	for _, m := range mets {
		forced := "0"
		if m.Forced {
			forced = "1"
		}
		rows = append(rows, []string{
			strconv.Itoa(m.Index), strconv.Itoa(m.TxCount), strconv.Itoa(m.LongestChain),
			f(m.IBP), f(m.IBPGas), strconv.FormatUint(m.ExecGas, 10), strconv.FormatUint(m.GasUsed, 10),
			strconv.FormatUint(m.Capacity, 10), f(m.Util), strconv.FormatUint(m.Makespan, 10), f(m.Speedup), forced,
			strconv.FormatUint(m.ClockGas, 10), strconv.FormatUint(m.DeferredGas, 10), strconv.FormatUint(m.GasLimitSpan, 10),
		})
	}
	writeCSV(path, rows)
}

func writeCSV(path string, rows [][]string) {
	fh, err := os.Create(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, "create csv:", err)
		os.Exit(1)
	}
	defer fh.Close()
	cw := csv.NewWriter(fh)
	_ = cw.WriteAll(rows)
	cw.Flush()
}

func mustConstraints(workers, gas uint64, lookahead uint) repack.Constraints {
	c, err := repack.NormalizeConstraints(repack.Constraints{Workers: workers, GasLimit: gas, LookaheadBatches: lookahead})
	if err != nil {
		fmt.Fprintln(os.Stderr, "constraints:", err)
		os.Exit(1)
	}
	return c
}

func f(v float64) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return "0"
	}
	return strconv.FormatFloat(v, 'f', 4, 64)
}

func splitNonEmpty(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return false })
	return out
}
