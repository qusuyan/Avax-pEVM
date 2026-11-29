package microbench

import (
	"encoding/csv"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/consensus/dummy"
	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/avalanchego/vms/evm/sync/customrawdb"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
)

// TestWrappedDeterministicPerf compares the executors built on the generic
// deterministic scheduler wrapper with the hand-written executors whose
// schedules they reproduce, on the same repacked blocks. It packs each
// (Zipf, workers) cell once, like BenchmarkRepackEndToEndMicrobench, and then
// replays the blocks under all four executors for several rounds, rotating
// the executor order every round so that drift and warm-up do not favor one
// of them. Each replay is one row of the CSV.
//
// Opt-in: WRAPPED_PERF=1. Knobs (defaults in parentheses):
//
//	WRAPPED_PERF_ZIPF           comma-separated Zipf values (0,1.0,1.5)
//	WRAPPED_PERF_WORKERS        comma-separated worker counts (4,8,16)
//	WRAPPED_PERF_ROUNDS         replays per executor and cell (5)
//	WRAPPED_PERF_PACKING        packing policy (cw_lazyopen75)
//	WRAPPED_PERF_TARGET_BLOCKS  measured blocks per cell (5)
//	WRAPPED_PERF_SEED           packing seed (42)
//	WRAPPED_PERF_CSV            output path (a file in the test's temp dir)
//	WRAPPED_PERF_EAGER          1 adds wrapped-deterministic-eager (off)
//	WRAPPED_PERF_EXECUTORS      comma-separated subset of the executors (all)
//
// The workload is BenchmarkRepackEndToEndMicrobench's: read-hash-write over
// 10k contracts with one key each, geometric keys/tx (mean 20) and hash rounds
// (mean 50), DeltaTxnState, Firewood.
func TestWrappedDeterministicPerf(t *testing.T) {
	if os.Getenv("WRAPPED_PERF") != "1" {
		t.Skip("set WRAPPED_PERF=1 to run")
	}
	zipfs := wrappedPerfFloats(t, "WRAPPED_PERF_ZIPF", []float64{0, 1.0, 1.5})
	workerCounts := wrappedPerfInts(t, "WRAPPED_PERF_WORKERS", []int{4, 8, 16})
	rounds := wrappedPerfInts(t, "WRAPPED_PERF_ROUNDS", []int{5})[0]
	targetBlocks := wrappedPerfInts(t, "WRAPPED_PERF_TARGET_BLOCKS", []int{5})[0]
	seed := uint64(wrappedPerfInts(t, "WRAPPED_PERF_SEED", []int{42})[0])
	packing := os.Getenv("WRAPPED_PERF_PACKING")
	if packing == "" {
		packing = packingPolicyLazyOpen
	}
	csvPath := os.Getenv("WRAPPED_PERF_CSV")
	if csvPath == "" {
		csvPath = filepath.Join(t.TempDir(), "wrapped_perf.csv")
	}
	executors := []repackExecSpec{
		{"deterministic", blockexecutor.ExecutorTypeDeterministic},
		{"wrapped-deterministic", blockexecutor.ExecutorTypeWrappedDeterministic},
		{"deterministic-block-stm", blockexecutor.ExecutorTypeDeterministicBlockSTM},
		{"wrapped-deterministic-block-stm", blockexecutor.ExecutorTypeWrappedDeterministicBlockSTM},
	}
	pairs := [][2]string{{"deterministic", "wrapped-deterministic"}, {"deterministic-block-stm", "wrapped-deterministic-block-stm"}}
	if os.Getenv("WRAPPED_PERF_EAGER") == "1" {
		executors = append(executors, repackExecSpec{"wrapped-deterministic-eager", blockexecutor.ExecutorTypeWrappedDeterministicEager})
		pairs = append(pairs, [2]string{"deterministic", "wrapped-deterministic-eager"})
	}
	if v := os.Getenv("WRAPPED_PERF_EXECUTORS"); v != "" {
		keep := make(map[string]bool)
		for _, name := range strings.Split(v, ",") {
			keep[strings.TrimSpace(name)] = true
		}
		var kept []repackExecSpec
		for _, ex := range executors {
			if keep[ex.name] {
				kept = append(kept, ex)
			}
		}
		if len(kept) == 0 {
			t.Fatalf("WRAPPED_PERF_EXECUTORS=%q matched no executor", v)
		}
		executors = kept
	}

	file, err := os.Create(csvPath)
	if err != nil {
		t.Fatalf("create %s: %v", csvPath, err)
	}
	defer file.Close()
	out := csv.NewWriter(file)
	if err := out.Write([]string{"zipf", "workers", "packing", "executor", "round", "order", "blocks", "txs", "gas",
		"exec_ms", "insert_ms", "worker_run_ms", "spin_wait_ms", "reexec", "validation_ms", "commit_ms"}); err != nil {
		t.Fatal(err)
	}

	base := repackE2EConfig{
		NumContracts: 10_000,
		NumKeys:      1,
		KeysPerTx:    20,
		HashRounds:   50,
		Operation:    ReadWrite,
		TargetBlocks: targetBlocks,
		TTL:          3,
		TxnStateType: parallel.TxnStateTypeDelta,
		StateScheme:  customrawdb.FirewoodScheme,
	}
	iter := 0
	for _, zs := range zipfs {
		for _, w := range workerCounts {
			cfg := base
			cfg.ZipfS, cfg.PackingPolicy, cfg.NumWorkers, cfg.GasLimit = zs, packing, w, repackPerWorkerGasLimit
			setup, schedules := newRepackE2ESetup(t, cfg, rand.New(rand.NewPCG(seed, 0)))
			txs := countRepackE2ETransactions(setup.BenchmarkBlocks)
			var gas uint64
			for _, blk := range setup.BenchmarkBlocks {
				gas += blk.GasUsed()
			}
			execMs := make(map[string][]float64)
			spinMs := make(map[string][]float64)
			for r := 0; r < rounds; r++ {
				for k := range executors {
					ex := executors[(k+r)%len(executors)]
					st := runWrappedPerfOnce(t, setup, schedules, ex.typ, w, iter)
					iter++
					execMs[ex.name] = append(execMs[ex.name], st.execMs)
					spinMs[ex.name] = append(spinMs[ex.name], st.spinMs)
					row := []string{
						strconv.FormatFloat(zs, 'f', 2, 64), strconv.Itoa(w), packing, ex.name, strconv.Itoa(r), strconv.Itoa(k),
						strconv.Itoa(len(setup.BenchmarkBlocks)), strconv.Itoa(txs), strconv.FormatUint(gas, 10),
						fmtMs(st.execMs), fmtMs(st.insertMs), fmtMs(st.workerRunMs), fmtMs(st.spinMs),
						strconv.FormatInt(st.reexec, 10), fmtMs(st.validationMs), fmtMs(st.commitMs),
					}
					if err := out.Write(row); err != nil {
						t.Fatal(err)
					}
					out.Flush()
				}
			}
			for _, pair := range pairs {
				if len(execMs[pair[0]]) == 0 || len(execMs[pair[1]]) == 0 {
					continue
				}
				hand, wrapped := median(execMs[pair[0]]), median(execMs[pair[1]])
				t.Logf("zipf %.2f w%d %d txs: %-24s exec %8.1f ms (spin %8.1f) | %-32s exec %8.1f ms (spin %8.1f) | ratio %.3f",
					zs, w, txs, pair[0], hand, median(spinMs[pair[0]]), pair[1], wrapped, median(spinMs[pair[1]]), wrapped/hand)
			}
		}
	}
	t.Logf("rows written to %s", csvPath)
}

type wrappedPerfStats struct {
	execMs, insertMs, workerRunMs, spinMs, validationMs, commitMs float64
	reexec                                                        int64
}

// runWrappedPerfOnce replays the benchmark blocks once under one executor, as
// one iteration of runRepackExecution does.
func runWrappedPerfOnce(t *testing.T, setup *Setup, schedules []*blockexecutor.Schedule, execType string, workers int, iter int) wrappedPerfStats {
	t.Helper()
	vmCfg := buildRepackVMConfig(repackE2EConfig{ExecutorType: execType, NumWorkers: workers, TxnStateType: parallel.TxnStateTypeDelta})
	chainDataDir := setup.ChainDataDir(iter)
	defer func() {
		if chainDataDir != "" {
			os.RemoveAll(chainDataDir)
		}
	}()
	chain, err := core.NewBlockChain(rawdb.NewMemoryDatabase(), setup.NewCacheConfig(iter), setup.Gspec,
		dummy.NewCoinbaseFaker(), vmCfg, common.Hash{}, false)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer chain.Stop()
	if err := insertRepackBlocks(chain, setup.DeployBlocks, nil, nil, false, false); err != nil {
		t.Fatalf("insert deploy blocks under %s: %v", execType, err)
	}
	core.ClearStats()
	start := time.Now()
	if err := insertRepackBlocks(chain, setup.BenchmarkBlocks, schedules, setup.DependencyDAGs, false, false); err != nil {
		t.Fatalf("insert benchmark blocks under %s: %v", execType, err)
	}
	insert := time.Since(start)
	if err := checkRepackReceiptsSuccessful(chain, setup.BenchmarkBlocks); err != nil {
		t.Fatalf("%s: %v", execType, err)
	}
	execTime, validationTime, commitTime, reexec, _, _, _, _, _, _, _, _, _, _, _, _, _, workerRunTime, workerSpinWaitTime := core.ReportStats()
	return wrappedPerfStats{
		execMs:       float64(execTime) / 1e6,
		insertMs:     float64(insert) / 1e6,
		workerRunMs:  float64(workerRunTime) / 1e6,
		spinMs:       float64(workerSpinWaitTime) / 1e6,
		validationMs: float64(validationTime) / 1e6,
		commitMs:     float64(commitTime) / 1e6,
		reexec:       reexec,
	}
}

func fmtMs(v float64) string { return strconv.FormatFloat(v, 'f', 3, 64) }

func median(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	if len(s)%2 == 1 {
		return s[len(s)/2]
	}
	return (s[len(s)/2-1] + s[len(s)/2]) / 2
}

func wrappedPerfInts(t *testing.T, env string, def []int) []int {
	v := os.Getenv(env)
	if v == "" {
		return def
	}
	var out []int
	for _, s := range strings.Split(v, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil {
			t.Fatalf("%s: parse %q: %v", env, s, err)
		}
		out = append(out, n)
	}
	return out
}

func wrappedPerfFloats(t *testing.T, env string, def []float64) []float64 {
	v := os.Getenv(env)
	if v == "" {
		return def
	}
	var out []float64
	for _, s := range strings.Split(v, ",") {
		f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		if err != nil {
			t.Fatalf("%s: parse %q: %v", env, s, err)
		}
		out = append(out, f)
	}
	return out
}
