package microbench

import (
	crand "crypto/rand"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
	"testing"
	"time"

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
	"github.com/ava-labs/libevm/metrics"
)

const (
	microbenchScenarioEnv = "PEVM_MICROBENCH_SCENARIO"
	microbenchScenarioCSV = "PEVM_MICROBENCH_SCENARIO_CSV"

	txnStateTypeSkipCoinbase = "skip-coinbase"
)

type executorCase struct {
	name         string
	executorType string
	workers      int
	txnStateType string
}

type opCase struct {
	name string
	op   OperationType
}

type benchmarkScenario struct {
	Name   string
	OpName string
	Config Config
}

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

// BenchmarkParallelEVM measures serial, OCC, and deterministic-MVCC EVM
// execution across a matrix of conflict scenarios. Each b.N iteration creates
// a fresh chain, inserts the deploy block outside the timer, then inserts
// NumBlocks benchmark blocks inside the timer so deployment overhead is
// excluded.
//
// Sub-benchmark naming:
//
//	BenchmarkParallelEVM/{executor}/numkeys_{k}/txperblock_{tpb}/zipf_{z}/op_{op}
//
// Sweep axes:
//   - executor: serial, sequential-validate_w{1,2,4,6,8}_{base,delta,skip-coinbase},
//     deterministic-mvcc_w{1,2,4,6,8}_{base,delta,skip-coinbase}
//   - operation: read (ReadOnly), write (WriteOnly)
//   - zipfS: 0.0, 0.5, 1.0, 1.5, 2.0
//   - numKeys: 1, 1000
//   - txsPerBlock: 20, 60, 100, 200, 300
//
// Fixed per scenario: NumContracts=10000, KeysPerTx=5, NumBlocks=200,
// StateScheme=Firewood.
func BenchmarkParallelEVM(b *testing.B) {
	if encoded := os.Getenv(microbenchScenarioEnv); encoded != "" {
		runSingleScenarioBenchmark(b, encoded)
		return
	}

	scenarios := buildBenchmarkScenarios()
	experimentDir := createBenchmarkExperimentDir(b)
	file, err := os.Create(filepath.Join(experimentDir, "benchmark_results.csv"))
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

	header := []string{"num_keys", "txs_per_block", "zipf", "op", "executor_type", "num_workers", "txn_state_type", "latency_ns_per_op", "exec_time_ms", "validate_time_ms", "commit_time_ms", "reexec", "first_execution_time_ms", "readset_validation_time_ms", "reexecution_time_ms", "write_set_commit_time_ms", "reexecution_first_exec_time_ms", "first_execution_finish_time_ms", "parallel_reader_time_ms", "first_execution_gas_ratio", "readset_validation_gas_ratio", "reexecution_gas_ratio", "write_set_commit_gas_ratio"}
	if err := writer.Write(header); err != nil {
		b.Fatalf("failed to write CSV header: %v", err)
	}

	for _, scenario := range scenarios {
		scenario := scenario
		b.Run(scenario.Name, func(b *testing.B) {
			runBenchmarkInSubprocess(b, scenario, writer, experimentDir)
		})
	}
}

func buildBenchmarkScenarios() []benchmarkScenario {
	executors := []executorCase{
		{name: blockexecutor.ExecutorTypeSequential, executorType: blockexecutor.ExecutorTypeSequential, workers: 0, txnStateType: ""},
		{name: "sequential-validate_w1_base", executorType: blockexecutor.ExecutorTypeSequentialValidate, workers: 1, txnStateType: parallel.TxnStateTypeBase},
		{name: "sequential-validate_w1_delta", executorType: blockexecutor.ExecutorTypeSequentialValidate, workers: 1, txnStateType: parallel.TxnStateTypeDelta},
		{name: "sequential-validate_w1_skip-coinbase", executorType: blockexecutor.ExecutorTypeSequentialValidate, workers: 1, txnStateType: txnStateTypeSkipCoinbase},
		{name: "deterministic-mvcc_w1_base", executorType: blockexecutor.ExecutorTypeDeterministicMVCC, workers: 1, txnStateType: parallel.TxnStateTypeBase},
		{name: "deterministic-mvcc_w1_delta", executorType: blockexecutor.ExecutorTypeDeterministicMVCC, workers: 1, txnStateType: parallel.TxnStateTypeDelta},
		{name: "deterministic-mvcc_w1_skip-coinbase", executorType: blockexecutor.ExecutorTypeDeterministicMVCC, workers: 1, txnStateType: txnStateTypeSkipCoinbase},
		{name: "sequential-validate_w2_base", executorType: blockexecutor.ExecutorTypeSequentialValidate, workers: 2, txnStateType: parallel.TxnStateTypeBase},
		{name: "sequential-validate_w2_delta", executorType: blockexecutor.ExecutorTypeSequentialValidate, workers: 2, txnStateType: parallel.TxnStateTypeDelta},
		{name: "sequential-validate_w2_skip-coinbase", executorType: blockexecutor.ExecutorTypeSequentialValidate, workers: 2, txnStateType: txnStateTypeSkipCoinbase},
		{name: "deterministic-mvcc_w2_base", executorType: blockexecutor.ExecutorTypeDeterministicMVCC, workers: 2, txnStateType: parallel.TxnStateTypeBase},
		{name: "deterministic-mvcc_w2_delta", executorType: blockexecutor.ExecutorTypeDeterministicMVCC, workers: 2, txnStateType: parallel.TxnStateTypeDelta},
		{name: "deterministic-mvcc_w2_skip-coinbase", executorType: blockexecutor.ExecutorTypeDeterministicMVCC, workers: 2, txnStateType: txnStateTypeSkipCoinbase},
		{name: "sequential-validate_w4_base", executorType: blockexecutor.ExecutorTypeSequentialValidate, workers: 4, txnStateType: parallel.TxnStateTypeBase},
		{name: "sequential-validate_w4_delta", executorType: blockexecutor.ExecutorTypeSequentialValidate, workers: 4, txnStateType: parallel.TxnStateTypeDelta},
		{name: "sequential-validate_w4_skip-coinbase", executorType: blockexecutor.ExecutorTypeSequentialValidate, workers: 4, txnStateType: txnStateTypeSkipCoinbase},
		{name: "deterministic-mvcc_w4_base", executorType: blockexecutor.ExecutorTypeDeterministicMVCC, workers: 4, txnStateType: parallel.TxnStateTypeBase},
		{name: "deterministic-mvcc_w4_delta", executorType: blockexecutor.ExecutorTypeDeterministicMVCC, workers: 4, txnStateType: parallel.TxnStateTypeDelta},
		{name: "deterministic-mvcc_w4_skip-coinbase", executorType: blockexecutor.ExecutorTypeDeterministicMVCC, workers: 4, txnStateType: txnStateTypeSkipCoinbase},
		{name: "sequential-validate_w6_base", executorType: blockexecutor.ExecutorTypeSequentialValidate, workers: 6, txnStateType: parallel.TxnStateTypeBase},
		{name: "sequential-validate_w6_delta", executorType: blockexecutor.ExecutorTypeSequentialValidate, workers: 6, txnStateType: parallel.TxnStateTypeDelta},
		{name: "sequential-validate_w6_skip-coinbase", executorType: blockexecutor.ExecutorTypeSequentialValidate, workers: 6, txnStateType: txnStateTypeSkipCoinbase},
		{name: "deterministic-mvcc_w6_base", executorType: blockexecutor.ExecutorTypeDeterministicMVCC, workers: 6, txnStateType: parallel.TxnStateTypeBase},
		{name: "deterministic-mvcc_w6_delta", executorType: blockexecutor.ExecutorTypeDeterministicMVCC, workers: 6, txnStateType: parallel.TxnStateTypeDelta},
		{name: "deterministic-mvcc_w6_skip-coinbase", executorType: blockexecutor.ExecutorTypeDeterministicMVCC, workers: 6, txnStateType: txnStateTypeSkipCoinbase},
		{name: "sequential-validate_w8_base", executorType: blockexecutor.ExecutorTypeSequentialValidate, workers: 8, txnStateType: parallel.TxnStateTypeBase},
		{name: "sequential-validate_w8_delta", executorType: blockexecutor.ExecutorTypeSequentialValidate, workers: 8, txnStateType: parallel.TxnStateTypeDelta},
		{name: "sequential-validate_w8_skip-coinbase", executorType: blockexecutor.ExecutorTypeSequentialValidate, workers: 8, txnStateType: txnStateTypeSkipCoinbase},
		{name: "deterministic-mvcc_w8_base", executorType: blockexecutor.ExecutorTypeDeterministicMVCC, workers: 8, txnStateType: parallel.TxnStateTypeBase},
		{name: "deterministic-mvcc_w8_delta", executorType: blockexecutor.ExecutorTypeDeterministicMVCC, workers: 8, txnStateType: parallel.TxnStateTypeDelta},
		{name: "deterministic-mvcc_w8_skip-coinbase", executorType: blockexecutor.ExecutorTypeDeterministicMVCC, workers: 8, txnStateType: txnStateTypeSkipCoinbase},
	}

	operations := []opCase{
		{"read", ReadOnly},
		{"write", WriteOnly},
		// Note: since gas computation requires reading the state, write-only workloads behave exactly like read-write
		// {"rw", ReadWrite},
	}

	zipfSVals := []float64{0.0, 0.5, 1.0, 1.5, 2.0}
	txPerBlock := []int{20, 60, 100, 200, 300}
	numKeys := []int{1, 1000}

	scenarios := make([]benchmarkScenario, 0, len(numKeys)*len(txPerBlock)*len(zipfSVals)*len(operations)*len(executors))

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
						cfg := baseCfg
						cfg.NumWorkers = exec.workers
						cfg.ExecutorType = exec.executorType
						cfg.TxnStateType = exec.txnStateType
						scenarios = append(scenarios, benchmarkScenario{
							Name:   exec.name + "/" + scenarioName,
							OpName: op.name,
							Config: cfg,
						})
					}
				}
			}
		}
	}

	return scenarios
}

func runSingleScenarioBenchmark(b *testing.B, encoded string) {
	var scenario benchmarkScenario
	fmt.Printf("scenario: %s\n", encoded)
	if err := json.Unmarshal([]byte(encoded), &scenario); err != nil {
		b.Fatalf("failed to decode %s: %v", microbenchScenarioEnv, err)
	}

	csvPath := os.Getenv(microbenchScenarioCSV)
	if csvPath == "" {
		b.Fatalf("%s must be set in subprocess mode", microbenchScenarioCSV)
	}

	file, err := os.Create(csvPath)
	if err != nil {
		b.Fatalf("failed to create scenario CSV %q: %v", csvPath, err)
	}
	writer := csv.NewWriter(file)
	defer func() {
		writer.Flush()
		if err := writer.Error(); err != nil {
			b.Fatalf("failed to flush scenario CSV %q: %v", csvPath, err)
		}
		if err := file.Close(); err != nil {
			b.Fatalf("failed to close scenario CSV %q: %v", csvPath, err)
		}
	}()

	metrics.EnabledExpensive = true
	runBenchmark(b, scenario.Config, scenario.OpName, writer)
}

func runBenchmarkInSubprocess(b *testing.B, scenario benchmarkScenario, writer *csv.Writer, experimentDir string) {
	b.Helper()

	encoded, err := json.Marshal(scenario)
	if err != nil {
		b.Fatalf("failed to encode scenario %q: %v", scenario.Name, err)
	}

	exe, err := os.Executable()
	if err != nil {
		b.Fatalf("failed to resolve test binary path: %v", err)
	}

	rowPath := filepath.Join(b.TempDir(), "scenario.csv")
	logPath := benchmarkLogPath(b, experimentDir, scenario.Name)
	args := []string{"-test.run=^$", "-test.bench=^BenchmarkParallelEVM$", "-test.benchtime=1x", "-test.count=1"}
	args = append(args, forwardedBenchmarkArgs()...)
	cmd := exec.Command(exe, args...)
	cmd.Dir = mustGetwd(b)
	cmd.Env = append(os.Environ(),
		microbenchScenarioEnv+"="+string(encoded),
		microbenchScenarioCSV+"="+rowPath,
	)
	output, err := cmd.CombinedOutput()
	if writeErr := os.WriteFile(logPath, output, 0o644); writeErr != nil {
		b.Fatalf("failed to write benchmark log for %q to %q: %v", scenario.Name, logPath, writeErr)
	}
	if err != nil {
		b.Fatalf("subprocess benchmark failed for %q: %v (log: %s)", scenario.Name, err, logPath)
	}

	row, err := readSingleCSVRow(rowPath)
	if err != nil {
		b.Fatalf("failed to read scenario CSV for %q: %v (log: %s)", scenario.Name, err, logPath)
	}
	if err := writer.Write(row); err != nil {
		b.Fatalf("failed to append scenario CSV row for %q: %v", scenario.Name, err)
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		b.Fatalf("failed to flush combined CSV after %q: %v", scenario.Name, err)
	}
}

func benchmarkGOMAXPROCSTarget(numWorkers int) int {
	target := 1
	if numWorkers > 0 {
		target = numWorkers
	}
	return target
}

func createBenchmarkExperimentDir(tb testing.TB) string {
	tb.Helper()

	experimentDir := filepath.Join(mustGetwd(tb), "experiment-"+randomExperimentID(tb))
	if err := os.MkdirAll(filepath.Join(experimentDir, "logs"), 0o755); err != nil {
		tb.Fatalf("failed to create benchmark experiment directory %q: %v", experimentDir, err)
	}
	return experimentDir
}

func benchmarkLogPath(tb testing.TB, experimentDir, scenarioName string) string {
	tb.Helper()

	logName := fmt.Sprintf("%s__n_%d.log", sanitizeBenchmarkFilename(scenarioName), benchmarkIterationCount(tb))
	return filepath.Join(experimentDir, "logs", logName)
}

func benchmarkIterationCount(tb testing.TB) int {
	tb.Helper()

	if b, ok := tb.(*testing.B); ok {
		return b.N
	}
	return 1
}

func randomExperimentID(tb testing.TB) string {
	tb.Helper()

	buf := make([]byte, 4)
	if _, err := crand.Read(buf); err != nil {
		tb.Fatalf("failed to generate experiment id: %v", err)
	}
	return time.Now().UTC().Format("20060102-150405") + "-" + hex.EncodeToString(buf)
}

func sanitizeBenchmarkFilename(name string) string {
	replacer := strings.NewReplacer("/", "__", "\\", "__", " ", "_")
	return replacer.Replace(name)
}

func forwardedBenchmarkArgs() []string {
	forwarded := make([]string, 0, len(os.Args))
	for _, arg := range os.Args[1:] {
		switch {
		case arg == "-test.run" || arg == "-test.bench":
			continue
		case hasTestFlagPrefix(arg, "-test.run="), hasTestFlagPrefix(arg, "-test.bench="):
			continue
		case hasTestFlagPrefix(arg, "-test.timeout="),
			hasTestFlagPrefix(arg, "-test.cpu="),
			hasTestFlagPrefix(arg, "-test.parallel="),
			hasTestFlagPrefix(arg, "-test.v="):
			forwarded = append(forwarded, arg)
		}
	}
	return forwarded
}

func hasTestFlagPrefix(arg, prefix string) bool {
	return len(arg) >= len(prefix) && arg[:len(prefix)] == prefix
}

func mustGetwd(tb testing.TB) string {
	tb.Helper()

	wd, err := os.Getwd()
	if err != nil {
		tb.Fatalf("failed to get working directory: %v", err)
	}
	return wd
}

func readSingleCSVRow(path string) ([]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	row, err := reader.Read()
	if err != nil {
		return nil, err
	}
	return row, nil
}

// runBenchmark is the inner loop for a single named scenario.
func runBenchmark(b *testing.B, cfg Config, opName string, writer *csv.Writer) {
	b.Helper()
	// restoreGOMAXPROCS := setBenchmarkGOMAXPROCS(cfg.NumWorkers)
	// defer restoreGOMAXPROCS()

	// Fixed seed for reproducibility across runs and executor types.
	rng := rand.New(rand.NewPCG(42, 0))
	// If we want to skip coinbase, we need to do it before setup so that we skip coinbase during chain creation
	vmCfg := buildVMConfig(cfg)
	setup := NewSetup(b, cfg, rng)

	b.StopTimer()
	// b.ReportAllocs()
	b.ResetTimer()

	var cumulativeExecTime int64
	var cumulativeValidationTime int64
	var cumulativeCommitTime int64
	var cumulativeReexec int64
	var cumulativeFirstExecutionTime int64
	var cumulativeReadSetValidationTime int64
	var cumulativeReexecutionTime int64
	var cumulativeWriteSetCommitTime int64
	var cumulativeReexecutionFirstExecTime int64
	var cumulativeFirstExecutionFinishTime int64
	var cumulativeParallelReaderTime int64
	var cumulativeFirstExecutionGasRatio float64
	var cumulativeReadSetValidationGasRatio float64
	var cumulativeReexecutionGasRatio float64
	var cumulativeWriteSetCommitGasRatio float64

	for i := 0; i < b.N; i++ {
		chainDataDir := setup.ChainDataDir(i)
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
			if chainDataDir != "" {
				if removeErr := os.RemoveAll(chainDataDir); removeErr != nil {
					b.Fatalf("RemoveAll chain data dir iter %d: %v", i, removeErr)
				}
			}
			b.Fatalf("InsertChain deploy iter %d: %v", i, err)
		}

		core.ClearStats()
		b.StartTimer()

		// Insert all benchmark blocks; this is the measured work.
		if _, err := chain.InsertChain(setup.BenchmarkBlocks); err != nil {
			b.StopTimer()
			chain.Stop()
			if chainDataDir != "" {
				if removeErr := os.RemoveAll(chainDataDir); removeErr != nil {
					b.Fatalf("RemoveAll chain data dir iter %d: %v", i, removeErr)
				}
			}
			b.Fatalf("InsertChain benchmark iter %d: %v", i, err)
		}

		b.StopTimer()
		execTime, validationTime, commitTime, reexec, firstExecutionTime, reexecutionTime, reexecutionFirstExecTime, firstExecutionFinishTime, parallelReaderTime, readSetValidationTime, writeSetCommitTime, firstExecutionGasRatio, readSetValidationGasRatio, reexecutionGasRatio, writeSetCommitGasRatio := core.ReportStats()
		b.ReportMetric(float64(execTime)/1e6, "execTimeMs")
		b.ReportMetric(float64(validationTime)/1e6, "validationTimeMs")
		b.ReportMetric(float64(commitTime)/1e6, "commitTimeMs")
		b.ReportMetric(float64(reexec), "reexec")
		b.ReportMetric(float64(parallelReaderTime)/1e6, "parallelReaderTimeMs")
		cumulativeExecTime += execTime
		cumulativeValidationTime += validationTime
		cumulativeCommitTime += commitTime
		cumulativeReexec += reexec
		cumulativeFirstExecutionTime += firstExecutionTime
		cumulativeReadSetValidationTime += readSetValidationTime
		cumulativeReexecutionTime += reexecutionTime
		cumulativeWriteSetCommitTime += writeSetCommitTime
		cumulativeReexecutionFirstExecTime += reexecutionFirstExecTime
		cumulativeFirstExecutionFinishTime += firstExecutionFinishTime
		cumulativeParallelReaderTime += parallelReaderTime
		cumulativeFirstExecutionGasRatio += firstExecutionGasRatio
		cumulativeReadSetValidationGasRatio += readSetValidationGasRatio
		cumulativeReexecutionGasRatio += reexecutionGasRatio
		cumulativeWriteSetCommitGasRatio += writeSetCommitGasRatio
		chain.Stop()
		if chainDataDir != "" {
			if err := os.RemoveAll(chainDataDir); err != nil {
				b.Fatalf("RemoveAll chain data dir iter %d: %v", i, err)
			}
		}
	}

	latencyPerOp := int64(0)
	execTime := float64(0)
	validationTime := float64(0)
	commitTime := float64(0)
	reexecute := float64(0)
	firstExecutionTime := float64(0)
	readSetValidationTime := float64(0)
	reexecutionTime := float64(0)
	writeSetCommitTime := float64(0)
	reexecutionFirstExecTime := float64(0)
	firstExecutionFinishTime := float64(0)
	parallelReaderTime := float64(0)
	firstExecutionGasRatio := float64(0)
	readSetValidationGasRatio := float64(0)
	reexecutionGasRatio := float64(0)
	writeSetCommitGasRatio := float64(0)
	if b.N > 0 {
		latencyPerOp = b.Elapsed().Nanoseconds() / int64(b.N)
		execTime = float64(cumulativeExecTime) / float64(b.N)
		validationTime = float64(cumulativeValidationTime) / float64(b.N)
		commitTime = float64(cumulativeCommitTime) / float64(b.N)
		reexecute = float64(cumulativeReexec) / float64(b.N)
		totalTxs := b.N * cfg.NumBlocks * cfg.TxsPerBlock
		parallelReaderTime = float64(cumulativeParallelReaderTime) / float64(totalTxs)
		firstExecutionTime = float64(cumulativeFirstExecutionTime) / float64(totalTxs)
		readSetValidationTime = float64(cumulativeReadSetValidationTime) / float64(totalTxs)
		writeSetCommitTime = float64(cumulativeWriteSetCommitTime) / float64(totalTxs)
		firstExecutionGasRatio = cumulativeFirstExecutionGasRatio / float64(totalTxs)
		readSetValidationGasRatio = cumulativeReadSetValidationGasRatio / float64(totalTxs)
		writeSetCommitGasRatio = cumulativeWriteSetCommitGasRatio / float64(totalTxs)
		if cumulativeReexec > 0 {
			reexecutionTime = float64(cumulativeReexecutionTime) / float64(cumulativeReexec)
			reexecutionGasRatio = cumulativeReexecutionGasRatio / float64(cumulativeReexec)
			reexecutionFirstExecTime = float64(cumulativeReexecutionFirstExecTime) / float64(cumulativeReexec)
			firstExecutionFinishTime = float64(cumulativeFirstExecutionFinishTime) / float64(cumulativeReexec)
		}
	}

	if err := writer.Write([]string{
		strconv.Itoa(cfg.NumKeys),
		strconv.Itoa(cfg.TxsPerBlock),
		strconv.FormatFloat(cfg.ZipfS, 'f', 1, 64),
		opName,
		cfg.executorType(),
		strconv.Itoa(cfg.NumWorkers),
		cfg.TxnStateType,
		strconv.FormatInt(latencyPerOp, 10),
		strconv.FormatFloat(execTime/1e6, 'f', 3, 64),
		strconv.FormatFloat(validationTime/1e6, 'f', 3, 64),
		strconv.FormatFloat(commitTime/1e6, 'f', 3, 64),
		strconv.FormatFloat(reexecute, 'f', 2, 64),
		strconv.FormatFloat(firstExecutionTime/1e6, 'f', 3, 64),
		strconv.FormatFloat(readSetValidationTime/1e6, 'f', 3, 64),
		strconv.FormatFloat(reexecutionTime/1e6, 'f', 3, 64),
		strconv.FormatFloat(writeSetCommitTime/1e6, 'f', 3, 64),
		strconv.FormatFloat(reexecutionFirstExecTime/1e6, 'f', 3, 64),
		strconv.FormatFloat(firstExecutionFinishTime/1e6, 'f', 3, 64),
		strconv.FormatFloat(parallelReaderTime/1e6, 'f', 3, 64),
		strconv.FormatFloat(firstExecutionGasRatio, 'f', 12, 64),
		strconv.FormatFloat(readSetValidationGasRatio, 'f', 12, 64),
		strconv.FormatFloat(reexecutionGasRatio, 'f', 12, 64),
		strconv.FormatFloat(writeSetCommitGasRatio, 'f', 12, 64),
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
	target := benchmarkGOMAXPROCSTarget(numWorkers)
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

	// TODO: Validate correctness - did we exclude setup blocks?
	numBlocks := len(setup.BenchmarkBlocks)
	txsPerBlock := 0
	if numBlocks > 0 {
		txsPerBlock = len(setup.BenchmarkBlocks[0].Transactions())
	}

	for i := 0; i < b.N; i++ {
		chainDataDir := setup.ChainDataDir(i)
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
			if chainDataDir != "" {
				if removeErr := os.RemoveAll(chainDataDir); removeErr != nil {
					b.Fatalf("RemoveAll chain data dir iter %d: %v", i, removeErr)
				}
			}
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
			if chainDataDir != "" {
				if removeErr := os.RemoveAll(chainDataDir); removeErr != nil {
					b.Fatalf("RemoveAll chain data dir iter %d: %v", i, removeErr)
				}
			}
			b.Fatalf("InsertChain benchmark iter %d: %v", i, err)
		}

		b.StopTimer()
		pprof.StopCPUProfile()
		execTime, validationTime, commitTime, reexec, firstExecutionTime, reexecutionTime, reexecutionFirstExecTime, firstExecutionFinishTime, parallelReaderTime, readSetValidationTime, writeSetCommitTime, firstExecutionGasRatio, readSetValidationGasRatio, reexecutionGasRatio, writeSetCommitGasRatio := core.ReportStats()
		b.ReportMetric(float64(execTime)/1e6, "execTimeMs")
		b.ReportMetric(float64(validationTime)/1e6, "validationTimeMs")
		b.ReportMetric(float64(commitTime)/1e6, "commitTimeMs")
		b.ReportMetric(float64(reexec), "reexec")
		if numBlocks > 0 && txsPerBlock > 0 {
			totalTxs := float64(numBlocks * txsPerBlock)
			b.ReportMetric(float64(firstExecutionTime)/totalTxs/1e6, "firstExecTimeMs")
			b.ReportMetric(float64(readSetValidationTime)/totalTxs/1e6, "readSetValidationTimeMs")
			b.ReportMetric(float64(writeSetCommitTime)/totalTxs/1e6, "writeSetCommitTimeMs")
			b.ReportMetric(float64(parallelReaderTime)/totalTxs/1e6, "parallelReaderTimeMs")
			b.ReportMetric(firstExecutionGasRatio/totalTxs, "firstExecutionGasRatio")
			b.ReportMetric(readSetValidationGasRatio/totalTxs, "readSetValidationGasRatio")
			b.ReportMetric(writeSetCommitGasRatio/totalTxs, "writeSetCommitGasRatio")
		}
		if reexec > 0 {
			b.ReportMetric(float64(reexecutionTime)/float64(reexec)/1e6, "reexecTimeMs")
			b.ReportMetric(float64(reexecutionFirstExecTime)/float64(reexec)/1e6, "reexecFirstExecTimeMs")
			b.ReportMetric(float64(firstExecutionFinishTime)/float64(reexec)/1e6, "firstExecFinishTimeMs")
			b.ReportMetric(reexecutionGasRatio/float64(reexec), "reexecutionGasRatio")
		}
		chain.Stop()
		if chainDataDir != "" {
			if err := os.RemoveAll(chainDataDir); err != nil {
				b.Fatalf("RemoveAll chain data dir iter %d: %v", i, err)
			}
		}
	}
}

// buildVMConfig returns the vm.Config for the given executor selection.
func buildVMConfig(cfg Config) vm.Config {
	txnStateType := normalizeBenchmarkTxnStateType(cfg.TxnStateType)
	if cfg.NumWorkers == 0 {
		return vm.Config{} // default serial executor
	}
	var executorFactory blockexecutor.Factory
	switch cfg.executorType() {
	case blockexecutor.ExecutorTypeSequentialValidate:
		executorFactory = blockexecutor.Factory(blockexecutor.NewSequentialValidateExecutorFactory)
	case blockexecutor.ExecutorTypeDeterministicMVCC:
		executorFactory = blockexecutor.Factory(blockexecutor.NewDeterministicMVCCExecutorFactory)
	default:
		panic(fmt.Sprintf("unsupported benchmark executor type %q", cfg.executorType()))
	}
	return vm.Config{
		ParallelExecutionType:    executorFactory,
		ParallelExecutionWorkers: cfg.NumWorkers,
		ParallelTxnStateType:     parallel.TxnStateFactoryByType(txnStateType),
	}
}

func normalizeBenchmarkTxnStateType(txnStateType string) string {
	if parallel.NormalizeTxnStateType(txnStateType) != txnStateTypeSkipCoinbase {
		core.SkipCoinbase = false
		return txnStateType
	}
	core.SkipCoinbase = true
	return parallel.TxnStateTypeBase
}
