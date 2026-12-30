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

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(p * float64(len(sorted)-1))
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func main() {
	var (
		captureArg   string
		policiesArg  string
		workersArg   string
		gasLimitArg  uint64
		lookahead    uint
		csvArg       string
		pendingOrder string
		emissionArg  string
	)
	flag.StringVar(&captureArg, "capture", "", "Path to the captured candidate stream (required).")
	flag.StringVar(&policiesArg, "policies", "cw_lazyopen75", "Comma-separated policy names to replay.")
	flag.StringVar(&workersArg, "workers", "2,3,4,5,6,7,8", "Comma-separated worker counts to replay.")
	flag.Uint64Var(&gasLimitArg, "gas-limit", 20000000, "Per-worker gas limit.")
	flag.UintVar(&lookahead, "lookahead-batches", 1000, "Maximum number of source blocks a transaction may wait before the builder seals it into a block (with -emission maxage-all, 1 = seal every source block).")
	flag.StringVar(&csvArg, "out", "", "Optional CSV output path.")
	flag.StringVar(&pendingOrder, "pending-order", "fifo", "Deferred-candidate retry order: fifo or gasdesc.")
	flag.StringVar(&emissionArg, "emission", "maxage", "Boundary emission strategy: maxage (force-emit only deferred transactions that have waited -lookahead-batches source blocks; the open block itself never ages), maxage-all (open-block transactions age too), or lookahead (the original barrier: force-drain everything every -lookahead-batches source blocks).")
	flag.Parse()

	order := repack.PendingFIFO
	if pendingOrder == "gasdesc" {
		order = repack.PendingGasDesc
	}
	emission, err := repack.ParseEmissionMode(emissionArg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	replayOpts := repack.ReplayOptions{PendingOrder: order, Emission: emission}

	if captureArg == "" {
		fmt.Fprintln(os.Stderr, "-capture is required")
		os.Exit(1)
	}

	events, err := repack.ReadCaptureStream(captureArg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "read capture:", err)
		os.Exit(1)
	}
	var startHeight uint64 = 1
	var numCandidates int
	for i := range events {
		if events[i].Batch != nil && startHeight == 1 {
			startHeight = events[i].Batch.Height
		}
		if events[i].Candidate != nil {
			numCandidates++
		}
	}
	fmt.Fprintf(os.Stderr, "loaded %d events (%d candidates), startHeight=%d\n", len(events), numCandidates, startHeight)

	policies := splitNonEmpty(policiesArg)
	workers := splitNonEmpty(workersArg)

	var rows [][]string
	header := []string{"policy", "workers", "packed_blocks", "packed_txs", "source_txs",
		"avg_packed_utilization", "median_util", "p25_util", "p75_util", "min_util", "max_util",
		"avg_packed_block_gas", "packed_total_gas", "max_packed_block_gas", "forced_block_count"}
	rows = append(rows, header)
	fmt.Printf("%-28s %3s %8s %10s %12s %8s %8s %10s %8s\n", "policy", "W", "blocks", "ptxs", "util", "median", "max", "nonceViol", "forced")

	for _, pname := range policies {
		for _, ws := range workers {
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
			summary, perBlock, nonceViol, err := repack.ReplayCaptureWithOptions(events, policy, constraints, startHeight, replayOpts)
			if err != nil {
				fmt.Fprintln(os.Stderr, "replay:", err)
				os.Exit(1)
			}
			sort.Float64s(perBlock)
			median := percentile(perBlock, 0.50)
			p25 := percentile(perBlock, 0.25)
			p75 := percentile(perBlock, 0.75)
			var minU, maxU float64
			if len(perBlock) > 0 {
				minU, maxU = perBlock[0], perBlock[len(perBlock)-1]
			}
			fmt.Printf("%-28s %3d %8d %10d %12.4f %8.4f %8.4f %10d %8d\n",
				pname, w, summary.PackedBlockCount, summary.PackedTxCount,
				summary.AveragePackedUtilization, median, maxU, nonceViol, summary.ForcedBlockCount)
			rows = append(rows, []string{
				pname, ws,
				strconv.Itoa(summary.PackedBlockCount),
				strconv.Itoa(summary.PackedTxCount),
				strconv.Itoa(summary.SourceTxCount),
				strconv.FormatFloat(summary.AveragePackedUtilization, 'f', 6, 64),
				strconv.FormatFloat(median, 'f', 6, 64),
				strconv.FormatFloat(p25, 'f', 6, 64),
				strconv.FormatFloat(p75, 'f', 6, 64),
				strconv.FormatFloat(minU, 'f', 6, 64),
				strconv.FormatFloat(maxU, 'f', 6, 64),
				strconv.FormatFloat(summary.AveragePackedBlockGas, 'f', 2, 64),
				strconv.FormatUint(summary.PackedTotalGas, 10),
				strconv.FormatUint(summary.MaxPackedBlockGas, 10),
				strconv.Itoa(summary.ForcedBlockCount),
			})
		}
	}

	if csvArg != "" {
		f, err := os.Create(csvArg)
		if err != nil {
			fmt.Fprintln(os.Stderr, "create csv:", err)
			os.Exit(1)
		}
		defer f.Close()
		cw := csv.NewWriter(f)
		_ = cw.WriteAll(rows)
		cw.Flush()
		fmt.Fprintln(os.Stderr, "wrote", csvArg)
	}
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
