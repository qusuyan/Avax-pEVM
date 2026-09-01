// Command txstats scans a height-keyed source-block LevelDB range and reports
// the per-transaction gas-limit / gas-used distribution — the input statistic
// that determines when a worst-case-reservation packer can no longer fit a
// transaction (see the cross-worker mark-full investigation).
package main

import (
	"flag"
	"fmt"
	"os"
	"sort"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/ava-labs/avalanchego/database/leveldb"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm"
	"github.com/ava-labs/avalanchego/tests/reexecute"
	"github.com/ava-labs/avalanchego/utils/logging"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/rlp"
)

func main() {
	var (
		dbDir      string
		start, end uint64
	)
	flag.StringVar(&dbDir, "db", "", "source block leveldb directory")
	flag.Uint64Var(&start, "start", 0, "first height (inclusive)")
	flag.Uint64Var(&end, "end", 0, "last height (inclusive)")
	flag.Parse()
	if dbDir == "" || start == 0 || end == 0 {
		fmt.Fprintln(os.Stderr, "usage: txstats -db <dir> -start <h> -end <h>")
		os.Exit(2)
	}

	evm.RegisterAllLibEVMExtras()

	db, err := leveldb.New(dbDir, []byte(`{"readOnly":true}`), logging.NoLog{}, prometheus.NewRegistry())
	if err != nil {
		fmt.Fprintln(os.Stderr, "open db:", err)
		os.Exit(1)
	}
	defer db.Close()

	var limits []uint64
	var totalGasUsed, totalLimit uint64
	blocks := 0
	// Track the max gas limit seen per source block to show how often a
	// "large" tx shows up.
	thresholds := []uint64{1_000_000, 2_000_000, 5_000_000, 8_000_000, 10_000_000, 15_000_000, 20_000_000}
	over := make(map[uint64]int)
	blocksWithOver := make(map[uint64]int)
	for h := start; h <= end; h++ {
		raw, err := db.Get(reexecute.BlockKey(h))
		if err != nil {
			fmt.Fprintf(os.Stderr, "missing block %d: %v\n", h, err)
			os.Exit(1)
		}
		block := new(types.Block)
		if err := rlp.DecodeBytes(raw, block); err != nil {
			fmt.Fprintf(os.Stderr, "decode block %d: %v\n", h, err)
			os.Exit(1)
		}
		blocks++
		totalGasUsed += block.GasUsed()
		var blockMax uint64
		for _, tx := range block.Transactions() {
			g := tx.Gas()
			limits = append(limits, g)
			totalLimit += g
			if g > blockMax {
				blockMax = g
			}
			for _, t := range thresholds {
				if g > t {
					over[t]++
				}
			}
		}
		for _, t := range thresholds {
			if blockMax > t {
				blocksWithOver[t]++
			}
		}
	}

	sort.Slice(limits, func(i, j int) bool { return limits[i] < limits[j] })
	n := len(limits)
	pct := func(p float64) uint64 { return limits[int(p*float64(n-1))] }
	fmt.Printf("blocks=%d txs=%d totalGasUsed=%d totalGasLimit=%d (limit/used=%.2f)\n",
		blocks, n, totalGasUsed, totalLimit, float64(totalLimit)/float64(totalGasUsed))
	fmt.Printf("gasLimit percentiles: p50=%d p90=%d p99=%d p99.9=%d max=%d\n",
		pct(0.50), pct(0.90), pct(0.99), pct(0.999), limits[n-1])
	fmt.Println("txs with gasLimit above threshold (and % of source blocks containing one):")
	for _, t := range thresholds {
		fmt.Printf("  >%8d: %6d txs (%.3f%%)  in %5d/%d blocks (%.1f%%)\n",
			t, over[t], 100*float64(over[t])/float64(n), blocksWithOver[t], blocks,
			100*float64(blocksWithOver[t])/float64(blocks))
	}
}
