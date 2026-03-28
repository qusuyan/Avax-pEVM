package microbench

import (
	"encoding/csv"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"runtime/pprof"
	"strconv"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/consensus/dummy"
	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/extstate"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	cparams "github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/customtypes"
	"github.com/ava-labs/avalanchego/vms/evm/sync/customrawdb"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/log"
)

// TestMain registers all libevm/coreth extras before any test or benchmark runs.
// Keep in sync with graft/coreth/core/main_test.go.
func TestMain(m *testing.M) {
	core.RegisterExtras()
	customtypes.Register()
	extstate.RegisterExtras()
	cparams.RegisterExtras()

	log.SetDefault(log.NewLogger(log.NewTerminalHandlerWithLevel(
		os.Stderr, log.LevelCrit, true,
	)))

	os.Exit(m.Run())
}

// BenchmarkParallelEVM measures parallel vs serial EVM execution across a
// matrix of conflict scenarios. Each b.N iteration creates a fresh chain,
// inserts the deploy block (outside the timer), then inserts NumBlocks
// benchmark blocks (inside the timer), so deployment overhead is excluded.
//
// Sub-benchmark naming:
//
//	BenchmarkParallelEVM/{executor}/op_{op}/contracts_{c}/zipf_{z}/keys_{k}/keyspertx_{kpt}
//
// Sweep axes:
//   - executor:     serial, parallel_w2, parallel_w4, parallel_w6, parallel_w8
//   - operation:    write (WriteOnly), rw (ReadWrite)
//   - zipfS:        0.0, 0.5, 0.8, 1.0 (0=uniform; 1=skew toward contract 0)
//   - numKeys:      1, 10, 100   		(keys available per contract)
//   - keysPerTx:    1, 5      			(keys accessed per transaction)
//   - txsPerBlock:  20, 60, 100		(transactions per block; higher = more opportunity for parallelism)
//
// Fixed: TxsPerBlock=20, NumBlocks=5.
func BenchmarkParallelEVM(b *testing.B) {
	type executorCase struct {
		name         string
		workers      int    // 0 = serial
		txnStateType string // only used for parallel executors; ignored otherwise
	}
	executors := []executorCase{
		{"serial", 0, ""}, // serial execution with default (serial) txn state
		{"parallel_w1_base", 1, parallel.TxnStateTypeBase},
		{"parallel_w1_delta", 1, parallel.TxnStateTypeDelta},
		{"parallel_w2_base", 2, parallel.TxnStateTypeBase},
		{"parallel_w2_delta", 2, parallel.TxnStateTypeDelta},
		{"parallel_w4_base", 4, parallel.TxnStateTypeBase},
		{"parallel_w4_delta", 4, parallel.TxnStateTypeDelta},
		{"parallel_w6_base", 6, parallel.TxnStateTypeBase},
		{"parallel_w6_delta", 6, parallel.TxnStateTypeDelta},
		{"parallel_w8_base", 8, parallel.TxnStateTypeBase},
		{"parallel_w8_delta", 8, parallel.TxnStateTypeDelta},
	}

	type opCase struct {
		name string
		op   OperationType
	}
	operations := []opCase{
		{"read", ReadOnly},
		{"write", WriteOnly},
		{"rw", ReadWrite},
	}

	zipfSVals := []float64{0.0, 0.5, 1.0, 1.5, 2.0}
	txPerBlock := []int{20, 60, 100, 200, 300}
	numKeys := []int{1, 1000}

	file, err := os.Create("benchmark_results.csv")
	if err != nil {
		b.Fatalf("failed to create CSV file: %v", err)
	}
	writer := csv.NewWriter(file)
	writer.Flush()
	defer func() {
		if err := writer.Error(); err != nil {
			b.Fatalf("failed to flush CSV writer: %v", err)
		}
		if err := file.Close(); err != nil {
			b.Fatalf("failed to close CSV file: %v", err)
		}
	}()

	header := []string{"num_keys", "txs_per_block", "zipf", "op", "num_workers", "txn_state_type", "latency_ns_per_op", "exec_time_ms", "validate_time_ms", "commit_time_ms", "reexec"}
	if err := writer.Write(header); err != nil {
		b.Fatalf("failed to write CSV header: %v", err)
	}

	for _, nk := range numKeys {
		for _, tpb := range txPerBlock {
			for _, zs := range zipfSVals {
				for _, op := range operations {
					baseCfg := Config{
						NumContracts: 10000,
						ZipfS:        zs,
						NumKeys:      nk,
						KeysPerTx:    5,
						TxsPerBlock:  tpb,
						NumBlocks:    200,
						Operation:    op.op,
						GasLimit:     defaultGasLimit,
						StateScheme:  customrawdb.FirewoodScheme,
					}
					scenarioName := fmt.Sprintf("numkeys_%d/txperblock_%d/zipf_%.1f/op_%s",
						nk, tpb, zs, op.name)

					for _, exec := range executors {
						exec := exec
						cfg := baseCfg
						cfg.NumWorkers = exec.workers
						cfg.TxnStateType = exec.txnStateType

						b.Run(exec.name+"/"+scenarioName, func(b *testing.B) {
							runBenchmark(b, cfg, op.name, writer)
						})
					}
				}
			}
		}
	}
}

// runBenchmark is the inner loop for a single named scenario.
func runBenchmark(b *testing.B, cfg Config, opName string, writer *csv.Writer) {
	b.Helper()
	// restoreGOMAXPROCS := setBenchmarkGOMAXPROCS(cfg.NumWorkers)
	// defer restoreGOMAXPROCS()

	// Fixed seed for reproducibility across runs and executor types.
	rng := rand.New(rand.NewPCG(42, 0))
	setup := NewSetup(b, cfg, rng)

	vmCfg := buildVMConfig(cfg)

	b.StopTimer()
	// b.ReportAllocs()
	b.ResetTimer()

	var cumulativeExecTime int64
	var cumulativeValidationTime int64
	var cumulativeCommitTime int64
	var cumulativeReexec int64

	for i := 0; i < b.N; i++ {
		db := rawdb.NewMemoryDatabase()
		chain, err := core.NewBlockChain(
			db, setup.NewCacheConfig(i), setup.Gspec,
			dummy.NewCoinbaseFaker(), vmCfg, common.Hash{}, false,
		)
		if err != nil {
			b.Fatalf("NewBlockChain iter %d: %v", i, err)
		}

		// Insert deploy block outside the timer; this commits contract state.
		if _, err := chain.InsertChain(setup.DeployBlocks); err != nil {
			chain.Stop()
			b.Fatalf("InsertChain deploy iter %d: %v", i, err)
		}

		core.ClearStats()
		b.StartTimer()

		// Insert all benchmark blocks; this is the measured work.
		if _, err := chain.InsertChain(setup.BenchmarkBlocks); err != nil {
			b.StopTimer()
			chain.Stop()
			b.Fatalf("InsertChain benchmark iter %d: %v", i, err)
		}

		b.StopTimer()
		execTime, validationTime, commitTime, reexec := core.ReportStats()
		b.ReportMetric(float64(execTime)/1e6, "execTimeMs")
		b.ReportMetric(float64(validationTime)/1e6, "validationTimeMs")
		b.ReportMetric(float64(commitTime)/1e6, "commitTimeMs")
		b.ReportMetric(float64(reexec), "reexec")
		cumulativeExecTime += execTime
		cumulativeValidationTime += validationTime
		cumulativeCommitTime += commitTime
		cumulativeReexec += reexec
		chain.Stop()
	}

	latencyPerOp := int64(0)
	execTime := float64(0)
	validationTime := float64(0)
	commitTime := float64(0)
	reexecute := float64(0)
	if b.N > 0 {
		latencyPerOp = b.Elapsed().Nanoseconds() / int64(b.N)
		execTime = float64(cumulativeExecTime) / float64(b.N)
		validationTime = float64(cumulativeValidationTime) / float64(b.N)
		commitTime = float64(cumulativeCommitTime) / float64(b.N)
		reexecute = float64(cumulativeReexec) / float64(b.N)
	}

	if err := writer.Write([]string{
		strconv.Itoa(cfg.NumKeys),
		strconv.Itoa(cfg.TxsPerBlock),
		strconv.FormatFloat(cfg.ZipfS, 'f', 1, 64),
		opName,
		strconv.Itoa(cfg.NumWorkers),
		cfg.TxnStateType,
		strconv.FormatInt(latencyPerOp, 10),
		strconv.FormatFloat(execTime/1e6, 'f', 3, 64),
		strconv.FormatFloat(validationTime/1e6, 'f', 3, 64),
		strconv.FormatFloat(commitTime/1e6, 'f', 3, 64),
		strconv.FormatFloat(reexecute, 'f', 2, 64),
	}); err != nil {
		b.Fatalf("failed to write CSV row: %v", err)
	}
	writer.Flush()
}

func BenchmarkProfileParallelEVM(b *testing.B) {
	baseCfg := Config{
		NumContracts: 10000,
		ZipfS:        0.0,
		NumKeys:      1,
		KeysPerTx:    5,
		TxsPerBlock:  100,
		NumBlocks:    200,
		Operation:    ReadOnly,
		TxnStateType: parallel.TxnStateTypeDelta,
		GasLimit:     defaultGasLimit,
		StateScheme:  customrawdb.FirewoodScheme,
	}

	// Fixed seed for reproducibility across runs and executor types.
	rng := rand.New(rand.NewPCG(42, 0))
	setup := NewSetup(b, baseCfg, rng)

	b.Run("serial", func(b *testing.B) {
		// Run serial
		cfg := baseCfg
		cfg.NumWorkers = 0           // serial execution for profiling baseline
		setup.TempBase = b.TempDir() // use new directory for new experiment
		vmCfg := buildVMConfig(cfg)
		profileBenchmark(b, setup, vmCfg, "serial.prof")
	})

	b.Run("parallel_w1_proc32", func(b *testing.B) {
		// Run parallel with 1 worker
		cfg := baseCfg
		cfg.NumWorkers = 1           // serial execution for profiling baseline
		setup.TempBase = b.TempDir() // use new directory for new experiment
		vmCfg := buildVMConfig(cfg)
		restoreGOMAXPROCS := setBenchmarkGOMAXPROCS(32)
		defer restoreGOMAXPROCS()
		profileBenchmark(b, setup, vmCfg, "parallel_w1_proc32.prof")
	})

	b.Run("parallel_w1_proc2", func(b *testing.B) {
		// Run parallel with 1 worker
		cfg := baseCfg
		cfg.NumWorkers = 1           // serial execution for profiling baseline
		setup.TempBase = b.TempDir() // use new directory for new experiment
		vmCfg := buildVMConfig(cfg)
		restoreGOMAXPROCS := setBenchmarkGOMAXPROCS(2)
		defer restoreGOMAXPROCS()
		profileBenchmark(b, setup, vmCfg, "parallel_w1_proc2.prof")
	})

	b.Run("parallel_w2_proc32", func(b *testing.B) {
		// Run parallel with 2 workers
		cfg := baseCfg
		cfg.NumWorkers = 2           // serial execution for profiling baseline
		setup.TempBase = b.TempDir() // use new directory for new experiment
		vmCfg := buildVMConfig(cfg)
		restoreGOMAXPROCS := setBenchmarkGOMAXPROCS(32)
		defer restoreGOMAXPROCS()
		profileBenchmark(b, setup, vmCfg, "parallel_w2_proc32.prof")
	})

	b.Run("parallel_w2_proc2", func(b *testing.B) {
		// Run parallel with 2 workers
		cfg := baseCfg
		cfg.NumWorkers = 2           // serial execution for profiling baseline
		setup.TempBase = b.TempDir() // use new directory for new experiment
		vmCfg := buildVMConfig(cfg)
		restoreGOMAXPROCS := setBenchmarkGOMAXPROCS(2)
		defer restoreGOMAXPROCS()
		profileBenchmark(b, setup, vmCfg, "parallel_w2_proc2.prof")
	})
}

func setBenchmarkGOMAXPROCS(numWorkers int) func() {
	target := 1
	if numWorkers > 0 {
		target = numWorkers
	}
	if override := os.Getenv("PEVM_BENCH_GOMAXPROCS"); override != "" {
		if parsed, err := strconv.Atoi(override); err == nil && parsed > 0 {
			target = parsed
		}
	}
	previous := runtime.GOMAXPROCS(target)
	return func() {
		runtime.GOMAXPROCS(previous)
	}
}

func profileBenchmark(b *testing.B, setup *Setup, vmCfg vm.Config, profName string) {
	b.Helper()

	b.StopTimer()
	b.ReportAllocs()
	b.ResetTimer()

	f, err := os.Create(profName)
	if err != nil {
		b.Fatalf("[os.Create](https://go.dev) error: %v", err)
	}
	defer f.Close()

	for i := 0; i < b.N; i++ {
		db := rawdb.NewMemoryDatabase()
		chain, err := core.NewBlockChain(
			db, setup.NewCacheConfig(i), setup.Gspec,
			dummy.NewCoinbaseFaker(), vmCfg, common.Hash{}, false,
		)
		if err != nil {
			b.Fatalf("NewBlockChain iter %d: %v", i, err)
		}

		// Insert deploy block outside the timer; this commits contract state.
		if _, err := chain.InsertChain(setup.DeployBlocks); err != nil {
			chain.Stop()
			b.Fatalf("InsertChain deploy iter %d: %v", i, err)
		}

		core.ClearStats()
		if err := pprof.StartCPUProfile(f); err != nil {
			b.Fatalf("[pprof.StartCPUProfile](https://go.dev) error: %v", err)
		}
		b.StartTimer()

		fmt.Printf("Benchmark Start\n")

		// Insert all benchmark blocks; this is the measured work.
		if _, err := chain.InsertChain(setup.BenchmarkBlocks); err != nil {
			b.StopTimer()
			pprof.StopCPUProfile()
			chain.Stop()
			b.Fatalf("InsertChain benchmark iter %d: %v", i, err)
		}

		b.StopTimer()
		pprof.StopCPUProfile()
		execTime, validationTime, commitTime, reexec := core.ReportStats()
		b.ReportMetric(float64(execTime)/1e6, "execTimeMs")
		b.ReportMetric(float64(validationTime)/1e6, "validationTimeMs")
		b.ReportMetric(float64(commitTime)/1e6, "commitTimeMs")
		b.ReportMetric(float64(reexec), "reexec")
		chain.Stop()
	}
}

// buildVMConfig returns the vm.Config for the given executor selection.
func buildVMConfig(cfg Config) vm.Config {
	if cfg.NumWorkers == 0 {
		return vm.Config{} // default serial executor
	}
	return vm.Config{
		ParallelExecutionType:    blockexecutor.Factory(blockexecutor.NewSequentialValidateExecutorFactory),
		ParallelExecutionWorkers: cfg.NumWorkers,
		ParallelTxnStateType:     parallel.TxnStateFactoryByType(cfg.TxnStateType),
	}
}
