package main

// critpath measures the FUNDAMENTAL parallelism ceiling of a captured tx stream,
// independent of any packing policy or block boundary. It builds the dependency
// DAG over the whole stream and reports the gas-weighted longest path (the
// critical path). The ideal parallel speedup of the entire workload is
// totalGas / criticalPathGas; with W workers it is min(W, that). This is the
// upper bound no packer/scheduler can beat, so it tells us how much of the
// achieved-speedup gap is recoverable vs. intrinsic to the workload.
//
// The path is weighted by all of a transaction's gas. The deterministic
// executors' worker clocks no longer count the SSTORE and LOG gas they defer, so a
// schedule's speedup measured on those clocks is in a different unit and is
// not bounded by this figure (doc/deferred_sstore_gas_todo.md, item 2).
//
// Two edge sets are reported:
//   - RAW only: true data dependencies (read-after-write). A perfect executor
//     with renaming/MVCC could in principle reach this.
//   - RAW+WAW+WAR: adds write-after-write and write-after-read, which the
//     cross-worker deterministic executor actually enforces via commit floors.
//     This is the ceiling for THIS executor family.
//
// It also sweeps worker counts to show where min(W, gasIBP) saturates.

import (
	"flag"
	"fmt"
	"os"
	"sort"

	"github.com/ava-labs/avalanchego/tests/repack"
)

func main() {
	var captureArg string
	var workersArg string
	var commutativeWriteOnly bool
	flag.StringVar(&captureArg, "capture", "", "captured candidate stream (required)")
	flag.StringVar(&workersArg, "workers", "2,4,6,8,16", "worker counts to report ceiling for")
	flag.BoolVar(&commutativeWriteOnly, "commutative-write-only", false,
		"model commutative balance deltas: drop write-only keys (written, ~never read) from WAW/WAR edges (coinbase reward path)")
	flag.Parse()
	if captureArg == "" {
		fmt.Fprintln(os.Stderr, "-capture required")
		os.Exit(1)
	}
	events, err := repack.ReadCaptureStream(captureArg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "read capture:", err)
		os.Exit(1)
	}

	// Pass 1: key frequencies (to surface the universal key and to build the
	// commutative write-only exclusion set).
	wFreq := make(map[uint64]int)
	rFreq := make(map[uint64]int)
	rwFreq := make(map[uint64]int)
	nTx := 0
	for i := range events {
		rec := events[i].Candidate
		if rec == nil {
			continue
		}
		nTx++
		for _, k := range rec.WriteKeys {
			wFreq[k]++
			rwFreq[k]++
		}
		for _, k := range rec.ReadKeys {
			rFreq[k]++
			rwFreq[k]++
		}
	}
	reportTop("most-written keys (write-set coverage)", wFreq, nTx)
	reportTop("most-touched keys (read|write coverage)", rwFreq, nTx)

	// A write-only key (written, never read) carries no real dependency once its
	// writes are commutative deltas: no reader depends on it (no RAW/WAR) and
	// delta-vs-delta WAW commutes. Excluding it models the coinbase reward path.
	excluded := make(map[uint64]bool)
	if commutativeWriteOnly {
		for k, wn := range wFreq {
			if wn > 0 && rFreq[k] == 0 {
				excluded[k] = true
			}
		}
		fmt.Printf(">> commutative-write-only: excluding %d write-only keys from WAW/WAR edges\n\n", len(excluded))
	}

	var raw, full chains
	raw.init()
	full.init()
	var totalGas uint64
	var totalTx int
	for i := range events {
		rec := events[i].Candidate
		if rec == nil {
			continue
		}
		totalTx++
		g := rec.SchedulerGas
		if g == 0 {
			g = rec.GasLimit
		}
		totalGas += g
		raw.step(rec, g, false, excluded)
		full.step(rec, g, true, excluded)
	}

	fmt.Printf("stream: %d txs, totalGas=%d\n\n", totalTx, totalGas)
	report("RAW-only (true data deps; renaming-executor ceiling)", raw, totalGas, totalTx)
	report("RAW+WAW+WAR (cross-worker deterministic-executor ceiling)", full, totalGas, totalTx)

	fmt.Printf("\nIdeal cores-busy ceiling = min(W, gasIBP). gasIBP(RAW)=%.2f gasIBP(full)=%.2f\n",
		ibp(totalGas, raw.maxGas), ibp(totalGas, full.maxGas))
	for _, ws := range splitU(workersArg) {
		fmt.Printf("  W=%-2d : RAW<=%.2f  full<=%.2f  (util ceiling RAW=%.3f full=%.3f)\n",
			ws, min(float64(ws), ibp(totalGas, raw.maxGas)), min(float64(ws), ibp(totalGas, full.maxGas)),
			min(1, ibp(totalGas, raw.maxGas)/float64(ws)), min(1, ibp(totalGas, full.maxGas)/float64(ws)))
	}
}

// chains tracks, per access key, the critical-path weight (gas) and hop count of
// the latest writer (RAW) and — for the full edge set — also the latest reader,
// so write-after-read / write-after-write edges extend the path too.
type chains struct {
	wGas   map[uint64]uint64 // key -> gas critical path ending at its latest writer
	wCnt   map[uint64]int
	rGas   map[uint64]uint64 // key -> gas critical path ending at its latest reader (full only)
	rCnt   map[uint64]int
	maxGas uint64
	maxCnt int
}

func (c *chains) init() {
	c.wGas = make(map[uint64]uint64)
	c.wCnt = make(map[uint64]int)
	c.rGas = make(map[uint64]uint64)
	c.rCnt = make(map[uint64]int)
}

func (c *chains) step(rec *repack.CandidateRecord, gas uint64, full bool, excluded map[uint64]bool) {
	// Predecessor = max critical path over all incoming edges.
	var predGas uint64
	var predCnt int
	take := func(g uint64, n int) {
		if g > predGas {
			predGas = g
		}
		if n > predCnt {
			predCnt = n
		}
	}
	for _, k := range rec.ReadKeys { // RAW: read-after-write
		if excluded[k] {
			continue
		}
		take(c.wGas[k], c.wCnt[k])
	}
	if full {
		for _, k := range rec.WriteKeys {
			if excluded[k] {
				continue
			}
			take(c.wGas[k], c.wCnt[k]) // WAW
			take(c.rGas[k], c.rCnt[k]) // WAR
		}
	}
	myGas := predGas + gas
	myCnt := predCnt + 1
	if myGas > c.maxGas {
		c.maxGas = myGas
	}
	if myCnt > c.maxCnt {
		c.maxCnt = myCnt
	}
	for _, k := range rec.WriteKeys {
		if excluded[k] {
			continue
		}
		if myGas > c.wGas[k] {
			c.wGas[k] = myGas
		}
		if myCnt > c.wCnt[k] {
			c.wCnt[k] = myCnt
		}
	}
	if full {
		for _, k := range rec.ReadKeys {
			if excluded[k] {
				continue
			}
			if myGas > c.rGas[k] {
				c.rGas[k] = myGas
			}
			if myCnt > c.rCnt[k] {
				c.rCnt[k] = myCnt
			}
		}
	}
}

func report(label string, c chains, totalGas uint64, totalTx int) {
	fmt.Printf("%s:\n", label)
	fmt.Printf("  longest gas chain = %d  (%.1f%% of total)  -> gas-IBP = %.2f\n",
		c.maxGas, 100*float64(c.maxGas)/float64(totalGas), ibp(totalGas, c.maxGas))
	fmt.Printf("  longest hop chain = %d  -> unit-IBP = %.2f\n", c.maxCnt, ibpI(totalTx, c.maxCnt))
}

func reportTop(label string, freq map[uint64]int, totalTx int) {
	type kv struct {
		k uint64
		n int
	}
	var top []kv
	for k, n := range freq {
		top = append(top, kv{k, n})
	}
	sort.Slice(top, func(i, j int) bool { return top[i].n > top[j].n })
	fmt.Printf("%s (top 6 of %d distinct keys):\n", label, len(freq))
	for i := 0; i < 6 && i < len(top); i++ {
		fmt.Printf("    key %016x : %d txs (%.1f%% of stream)\n", top[i].k, top[i].n, 100*float64(top[i].n)/float64(totalTx))
	}
	fmt.Println()
}

func ibp(total, chain uint64) float64 {
	if chain == 0 {
		return 0
	}
	return float64(total) / float64(chain)
}
func ibpI(total, chain int) float64 {
	if chain == 0 {
		return 0
	}
	return float64(total) / float64(chain)
}
func min(a, b float64) float64 {
	if a < b {
		return a
	}
	return b
}
func splitU(s string) []int {
	var out []int
	n := 0
	ok := false
	for i := 0; i <= len(s); i++ {
		if i < len(s) && s[i] >= '0' && s[i] <= '9' {
			n = n*10 + int(s[i]-'0')
			ok = true
		} else {
			if ok {
				out = append(out, n)
			}
			n, ok = 0, false
		}
	}
	return out
}
