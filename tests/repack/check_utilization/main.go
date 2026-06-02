package main

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/ava-labs/avalanchego/database"
	"github.com/ava-labs/avalanchego/database/leveldb"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm"
	"github.com/ava-labs/avalanchego/tests/reexecute"
	"github.com/ava-labs/avalanchego/utils/logging"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/rlp"
	"github.com/prometheus/client_golang/prometheus"
)

func init() {
	evm.RegisterAllLibEVMExtras()
}

// summaryJSON is the partial schema we care about from summary.json.
type summaryJSON struct {
	Constraints struct {
		Workers  int    `json:"Workers"`
		GasLimit uint64 `json:"GasLimit"`
	} `json:"constraints"`
	AveragePackedUtilization float64 `json:"average_packed_utilization"`
}

func main() {
	var (
		dbDir        string
		summaryPath  string
		outPath      string
		defaultLimit uint64
	)
	flag.StringVar(&dbDir, "db", "", "destination leveldb directory (required)")
	flag.StringVar(&summaryPath, "summary", "", "path to summary.json (default: <db>/summary.json)")
	flag.StringVar(&outPath, "out", "", "per-block CSV output path (default: stdout)")
	flag.Uint64Var(&defaultLimit, "default-limit", 0, "override default per-worker gas limit (default: from summary.json)")
	flag.Parse()

	if dbDir == "" {
		fmt.Fprintln(os.Stderr, "usage: check_utilization -db <leveldb_dir> [-summary <path>] [-out <csv>] [-default-limit <gas>]")
		os.Exit(2)
	}
	if summaryPath == "" {
		summaryPath = filepath.Join(dbDir, "summary.json")
	}

	// Load summary.json. Tolerate absence when -default-limit is set.
	var (
		summary           summaryJSON
		haveSummary       bool
		summaryUtilReport = "<missing>"
	)
	if data, err := os.ReadFile(summaryPath); err == nil {
		if err := json.Unmarshal(data, &summary); err != nil {
			fmt.Fprintf(os.Stderr, "parse summary.json (%s): %v\n", summaryPath, err)
			os.Exit(1)
		}
		haveSummary = true
		summaryUtilReport = fmt.Sprintf("%.9f", summary.AveragePackedUtilization)
	} else if !errors.Is(err, os.ErrNotExist) {
		fmt.Fprintf(os.Stderr, "read summary.json (%s): %v\n", summaryPath, err)
		os.Exit(1)
	}

	// Resolve default per-worker limit and worker count.
	if defaultLimit == 0 {
		if !haveSummary {
			fmt.Fprintf(os.Stderr, "summary.json not found at %s and -default-limit not set\n", summaryPath)
			os.Exit(1)
		}
		defaultLimit = summary.Constraints.GasLimit
	}
	workers := summary.Constraints.Workers
	if workers <= 0 {
		fmt.Fprintf(os.Stderr, "summary.json missing or invalid constraints.Workers (got %d)\n", workers)
		os.Exit(1)
	}
	if defaultLimit == 0 {
		fmt.Fprintln(os.Stderr, "default per-worker gas limit is 0; pass -default-limit or fix summary.json")
		os.Exit(1)
	}

	db, err := leveldb.New(dbDir, nil, logging.NoLog{}, prometheus.NewRegistry())
	if err != nil {
		fmt.Fprintf(os.Stderr, "open db (%s): %v\n", dbDir, err)
		os.Exit(1)
	}
	defer db.Close()

	// Open CSV sink (file or stdout).
	var csvW io.Writer = os.Stdout
	if outPath != "" {
		f, err := os.Create(outPath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "create csv (%s): %v\n", outPath, err)
			os.Exit(1)
		}
		defer f.Close()
		csvW = f
	}
	if _, err := fmt.Fprintln(csvW, "height,num_txns,used_gas,effective_per_worker_limit,per_block_capacity,utilization,effective_per_worker_limit_source"); err != nil {
		fmt.Fprintf(os.Stderr, "write csv header: %v\n", err)
		os.Exit(1)
	}

	// Iterate block keys. Block keys are 8 raw big-endian bytes (first byte
	// 0x00 for any realistic height < 2^56), while schedule keys start with
	// "sch/". Starting from BlockKey(0) and stopping when we encounter a key
	// whose length isn't 8 catches the transition into the schedule keyspace.
	iter := db.NewIteratorWithStart(reexecute.BlockKey(0))
	defer iter.Release()

	var (
		blocksRead    uint64
		blocksRaised  uint64
		totalUsedGas  uint64
		totalCapacity uint64
		sumOfRatios   float64
	)
	for iter.Next() {
		key := iter.Key()
		if len(key) != database.Uint64Size {
			// Reached a non-block key (e.g., "sch/..."). Stop.
			break
		}
		height := binary.BigEndian.Uint64(key)

		block := new(types.Block)
		if err := rlp.DecodeBytes(iter.Value(), block); err != nil {
			fmt.Fprintf(os.Stderr, "decode block at height %d: %v\n", height, err)
			os.Exit(1)
		}

		// Attempt to fetch the schedule. Absence is tolerated.
		var schedule *blockexecutor.Schedule
		schedBytes, err := db.Get(reexecute.ScheduleKey(height))
		switch {
		case err == nil:
			schedule, err = reexecute.DecodeSchedule(schedBytes)
			if err != nil {
				fmt.Fprintf(os.Stderr, "decode schedule at height %d: %v\n", height, err)
				os.Exit(1)
			}
		case errors.Is(err, database.ErrNotFound):
			schedule = nil
		default:
			fmt.Fprintf(os.Stderr, "get schedule at height %d: %v\n", height, err)
			os.Exit(1)
		}

		txs := block.Transactions()
		numTxns := len(txs)
		usedGas := block.Header().GasUsed

		effective := defaultLimit
		source := "default"
		if schedule != nil {
			if len(schedule.Txs) != numTxns {
				fmt.Fprintf(os.Stderr, "warning: schedule/tx count mismatch at height %d (schedule=%d, block=%d); skipping block\n", height, len(schedule.Txs), numTxns)
				continue
			}
			source = "schedule"
			for i, tx := range txs {
				need := schedule.Txs[i].Execute.Gas + tx.Gas()
				if need > effective {
					effective = need
				}
			}
		}
		if effective > defaultLimit {
			blocksRaised++
		}

		capacity := effective * uint64(workers)
		var ratio float64
		if capacity > 0 {
			ratio = float64(usedGas) / float64(capacity)
		}

		if _, err := fmt.Fprintf(csvW, "%d,%d,%d,%d,%d,%.9f,%s\n", height, numTxns, usedGas, effective, capacity, ratio, source); err != nil {
			fmt.Fprintf(os.Stderr, "write csv row: %v\n", err)
			os.Exit(1)
		}

		blocksRead++
		totalUsedGas += usedGas
		totalCapacity += capacity
		sumOfRatios += ratio
	}
	if err := iter.Error(); err != nil {
		fmt.Fprintf(os.Stderr, "iterator error: %v\n", err)
		os.Exit(1)
	}

	var aggregate float64
	if totalCapacity > 0 {
		aggregate = float64(totalUsedGas) / float64(totalCapacity)
	}
	var meanPerBlock float64
	if blocksRead > 0 {
		meanPerBlock = sumOfRatios / float64(blocksRead)
	}

	fmt.Printf("Blocks read:                 %d\n", blocksRead)
	fmt.Printf("Default per-worker limit:    %d\n", defaultLimit)
	fmt.Printf("Workers:                     %d\n", workers)
	fmt.Printf("Blocks where limit was raised above default: %d\n", blocksRaised)
	fmt.Printf("Total used gas:              %d\n", totalUsedGas)
	fmt.Printf("Total capacity:              %d\n", totalCapacity)
	fmt.Printf("Aggregate utilization:       %.9f   (= total_used_gas / total_capacity)\n", aggregate)
	fmt.Printf("Mean per-block utilization:  %.9f   (= mean of per-block ratios)\n", meanPerBlock)
	fmt.Printf("summary.json reported value: %s   (for comparison)\n", summaryUtilReport)
}
