// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/ava-labs/avalanchego/api/metrics"
	"github.com/ava-labs/avalanchego/database/leveldb"
	"github.com/ava-labs/avalanchego/database/meterdb"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/avalanchego/graft/coreth/core/repackflags"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm"
	"github.com/ava-labs/avalanchego/snow/engine/snowman/block"
	"github.com/ava-labs/avalanchego/tests"
	"github.com/ava-labs/avalanchego/tests/fixture/tmpnet"
	"github.com/ava-labs/avalanchego/tests/reexecute"
	"github.com/ava-labs/avalanchego/utils/constants"
	"github.com/ava-labs/avalanchego/utils/logging"
	"github.com/ava-labs/avalanchego/utils/metric"
	"github.com/ava-labs/avalanchego/utils/perms"
	"github.com/ava-labs/avalanchego/utils/profiler"
	"github.com/ava-labs/avalanchego/utils/timer"
)

const (
	cpuProfileFileEnv = "CORETH_CPU_PPROF_FILE"

	parallelTxnStateTypeKey = "parallel-txn-state-type"
	baseTxnStateType        = "base"
)

var (
	blockDirArg        string
	currentStateDirArg string
	startBlockArg      uint64
	endBlockArg        uint64
	chanSizeArg        int
	parallelWorkersArg int
	executionTimeout   time.Duration
	labelsArg          string

	pprofDirArg                string
	metricsServerEnabledArg    bool
	metricsServerPortArg       uint64
	metricsCollectorEnabledArg bool

	networkUUID string = uuid.NewString()
	labels             = map[string]string{
		"job":               "c-chain-reexecution",
		"is_ephemeral_node": "false",
		"chain":             "C",
		"network_uuid":      networkUUID,
	}

	configKey         = "config"
	defaultConfigKey  = "default"
	predefinedConfigs = map[string]string{
		defaultConfigKey: `{}`,
		"archive": `{
			"pruning-enabled": false
		}`,
		"firewood": `{
			"state-scheme": "firewood",
			"snapshot-cache": 0,
			"pruning-enabled": true,
			"state-sync-enabled": false
		}`,
		"firewood-archive": `{
			"state-scheme": "firewood",
			"snapshot-cache": 0,
			"pruning-enabled": false,
			"state-sync-enabled": false
		}`,
		"serial": `{}`,
		"parallel-sequential-base": `{
			"parallel-execution-type": "sequential",
			"parallel-txn-state-type": "base"
		}`,
		"parallel-sequential-delta": `{
			"parallel-execution-type": "sequential",
			"parallel-txn-state-type": "delta"
		}`,
		"parallel-sequential-validate-base": `{
			"parallel-execution-type": "sequential-validate",
			"parallel-txn-state-type": "base"
		}`,
		"parallel-sequential-validate-delta": `{
			"parallel-execution-type": "sequential-validate",
			"parallel-txn-state-type": "delta"
		}`,
		"parallel-deterministic-base": `{
			"parallel-execution-type": "deterministic",
			"parallel-txn-state-type": "base"
		}`,
		"parallel-deterministic-delta": `{
			"parallel-execution-type": "deterministic",
			"parallel-txn-state-type": "delta"
		}`,
		// Deterministic executor with the block-wide shared gas admission used
		// by the OCC executors. Same scheduler and MVCC bookkeeping as
		// "deterministic", swapped admission only. Intended for measuring
		// the overhead contributed by per-worker gas admission. See
		// doc/done/deterministic_shared_gas_design.md.
		"parallel-deterministic-shared-gas-base": `{
			"parallel-execution-type": "deterministic-shared-gas",
			"parallel-txn-state-type": "base"
		}`,
		"parallel-deterministic-shared-gas-delta": `{
			"parallel-execution-type": "deterministic-shared-gas",
			"parallel-txn-state-type": "delta"
		}`,
		// Prebuilt-schedule deterministic executor. Requires that each block in
		// the replay range have its schedule stored at
		// reexecute.ScheduleKey(height) in the source LevelDB (produced by a
		// schedule-emitting policy such as CrossWorkerConflictPolicy). See
		// doc/reexecute_with_prebuilt_schedule_design.md.
		"parallel-deterministic-prebuilt-delta": `{
			"parallel-execution-type": "deterministic-prebuilt",
			"parallel-txn-state-type": "delta"
		}`,
		// BlockSTM accepts both Base and Delta txn states. The delta variant
		// aggregates BalanceWriteDelta entries through the per-key history;
		// see doc/block_stm_delta_design.md.
		"parallel-block-stm-base": `{
			"parallel-execution-type": "block-stm",
			"parallel-txn-state-type": "base"
		}`,
		"parallel-block-stm-delta": `{
			"parallel-execution-type": "block-stm",
			"parallel-txn-state-type": "delta"
		}`,
		// Deterministic BlockSTM: BlockSTM's publish-at-execution model with
		// a fully deterministic schedule (least-gas claim gate with a
		// pre-claim barrier, per-worker gas admission with
		// final-executions-only budgeting, gas+txIndex-filtered append-only
		// store). Replays ordinary sequentially-filled blocks like
		// "block-stm"; determinism does not depend on block packing. Accepts
		// both txn states. See doc/done/deterministic_block_stm_design.md.
		"parallel-deterministic-block-stm-base": `{
			"parallel-execution-type": "deterministic-block-stm",
			"parallel-txn-state-type": "base"
		}`,
		"parallel-deterministic-block-stm-delta": `{
			"parallel-execution-type": "deterministic-block-stm",
			"parallel-txn-state-type": "delta"
		}`,
		// Informed: BlockSTM's block state scheduled from the per-block
		// dependency DAG the repack builder stores next to the block
		// (pack -emit-dag); each tx runs once after its DAG predecessors,
		// no validation. Needs a DAG for every replayed block. Delta txn
		// state only: the builder records the DAG with it, and under the
		// base txn state balance credits become read-modify-writes the DAG
		// does not order (assumed, not checked). See
		// doc/done/informed_executor_todo.md.
		"parallel-informed-delta": `{
			"parallel-execution-type": "informed",
			"parallel-txn-state-type": "delta"
		}`,
	}

	configNameArg  string
	runnerTypeArg  string
	configBytesArg []byte

	benchmarkOutputFileArg string
	opLatencyOutputFileArg string
	repackedBlock          bool
)

func startCPUProfileFromEnv() (*os.File, error) {
	path := strings.TrimSpace(os.Getenv(cpuProfileFileEnv))
	if path == "" {
		return nil, nil
	}

	if dir := filepath.Dir(path); dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create CPU profile directory: %w", err)
		}
	}

	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open CPU profile file: %w", err)
	}
	if err := pprof.StartCPUProfile(file); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("start CPU profile: %w", err)
	}
	return file, nil
}

func init() {
	evm.RegisterAllLibEVMExtras()

	flag.StringVar(&blockDirArg, "block-dir", blockDirArg, "Block DB directory to read from during re-execution.")
	flag.StringVar(&currentStateDirArg, "current-state-dir", currentStateDirArg, "Current state directory including VM DB and Chain Data Directory for re-execution.")
	flag.Uint64Var(&startBlockArg, "start-block", 101, "Start block to begin execution (exclusive).")
	flag.Uint64Var(&endBlockArg, "end-block", 200, "End block to end execution (inclusive).")
	flag.IntVar(&chanSizeArg, "chan-size", 100, "Size of the channel to use for block processing.")
	flag.IntVar(&parallelWorkersArg, "parallel-workers", 0, "Override the VM config's parallel-execution-workers value. Use 0 to keep the preset/default value.")
	flag.DurationVar(&executionTimeout, "execution-timeout", 0, "Benchmark execution timeout. After this timeout has elapsed, terminate the benchmark without error. If 0, no timeout is applied.")

	flag.StringVar(&pprofDirArg, "pprof-dir", "", "Directory to write cpu, mem, and lock profiles. Empty to disable.")
	flag.BoolVar(&metricsServerEnabledArg, "metrics-server-enabled", false, "Whether to enable the metrics server.")
	flag.Uint64Var(&metricsServerPortArg, "metrics-server-port", 0, "The port the metrics server will listen to.")
	flag.BoolVar(&metricsCollectorEnabledArg, "metrics-collector-enabled", false, "Whether to enable the metrics collector (if true, then metrics-server-enabled must be true as well).")
	flag.StringVar(&labelsArg, "labels", "", "Comma separated KV list of metric labels to attach to all exported metrics. Ex. \"owner=tim,runner=snoopy\"")

	predefinedConfigKeys := slices.Collect(maps.Keys(predefinedConfigs))
	slices.Sort(predefinedConfigKeys)
	predefinedConfigOptionsStr := fmt.Sprintf("[%s]", strings.Join(predefinedConfigKeys, ", "))
	flag.StringVar(&configNameArg, configKey, defaultConfigKey, fmt.Sprintf("Specifies the predefined config to use for the VM. Options include %s. Multiple presets can be composed with '+', for example firewood+parallel-deterministic-delta.", predefinedConfigOptionsStr))
	flag.StringVar(&runnerTypeArg, "runner", "dev", "Type/label of the runner executing this test. Added as a metric label and to the benchmark name for grouping results.")

	flag.StringVar(&benchmarkOutputFileArg, "benchmark-output-file", benchmarkOutputFileArg, "Filepath where benchmark results will be written to.")
	flag.BoolVar(&repackedBlock, "repacked", false, "Whether the blocks being re-executed is a repacked block.")
	flag.StringVar(&opLatencyOutputFileArg, "op-latency-output-file", opLatencyOutputFileArg, "Filepath where, for every transaction, the latency of its EVM instructions and other work, per row such as (opcode, gas cost), will be written to, block by block, as CSV (see README.md; scripts/analysis/op_latency_breakdown.py analyses it). Only the serial path and parallel-deterministic-prebuilt-delta record transactions. Setting this enables per-instruction timing, which slows down execution. Empty to disable.")

	if strings.HasSuffix(os.Args[0], ".test") {
		return
	}

	flag.Parse()

	if metricsCollectorEnabledArg {
		metricsServerEnabledArg = true
	}

	if repackedBlock {
		repackflags.SkipRepackAccountChecks = true
	}

	customLabels, err := parseCustomLabels(labelsArg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to parse labels: %v\n", err)
		os.Exit(1)
	}
	maps.Copy(labels, customLabels)

	// Set the config from the predefined configs and add to custom labels for the job.
	configBytesArg, err = resolvePredefinedConfig(configNameArg, map[string]any{"parallel-execution-workers": parallelWorkersArg})
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid config name %q: %v. Valid options include %s.\n", configNameArg, err, predefinedConfigOptionsStr)
		os.Exit(1)
	}
	labels[configKey] = configNameArg

	// Set the runner label on the metrics.
	labels["runner"] = runnerTypeArg
}

func resolvePredefinedConfig(configName string, baseConfig map[string]any) ([]byte, error) {
	parts := strings.Split(configName, "+")
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("empty preset name")
		}
		configStr, ok := predefinedConfigs[part]
		if !ok {
			return nil, fmt.Errorf("unknown preset %q", part)
		}
		fragment := make(map[string]any)
		if err := json.Unmarshal([]byte(configStr), &fragment); err != nil {
			return nil, fmt.Errorf("failed to decode preset %q: %w", part, err)
		}
		maps.Copy(baseConfig, fragment)
	}
	configBytes, err := json.Marshal(baseConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to encode merged config: %w", err)
	}
	return configBytes, nil
}

func main() {
	tc := tests.NewTestContext(tests.NewDefaultLogger("c-chain-reexecution"))
	tc.SetDefaultContextParent(context.Background())
	defer tc.RecoverAndExit()

	benchmarkName := fmt.Sprintf(
		"BenchmarkReexecuteRange/[%d,%d]-Config-%s-Runner-%s",
		startBlockArg,
		endBlockArg,
		configNameArg,
		runnerTypeArg,
	)

	benchmarkReexecuteRange(
		tc,
		benchmarkName,
		blockDirArg,
		currentStateDirArg,
		configBytesArg,
		startBlockArg,
		endBlockArg,
		chanSizeArg,
		metricsServerEnabledArg,
		metricsServerPortArg,
		metricsCollectorEnabledArg,
		benchmarkOutputFileArg,
	)
}

func benchmarkReexecuteRange(
	tc tests.TestContext,
	benchmarkName string,
	blockDir string,
	currentStateDir string,
	configBytes []byte,
	startBlock uint64,
	endBlock uint64,
	chanSize int,
	metricsServerEnabled bool,
	metricsPort uint64,
	metricsCollectorEnabled bool,
	benchmarkOutputFile string,
) {
	r := require.New(tc)
	ctx := tc.GetDefaultContextParent()

	// Create the prefix gatherer passed to the VM and register it with the top-level,
	// labeled gatherer.
	prefixGatherer := metrics.NewPrefixGatherer()

	vmMultiGatherer := metrics.NewPrefixGatherer()
	r.NoError(prefixGatherer.Register("avalanche_evm", vmMultiGatherer))

	meterVMRegistry := prometheus.NewRegistry()
	r.NoError(prefixGatherer.Register("avalanche_meterchainvm", meterVMRegistry))

	// consensusRegistry includes the chain="C" label and the prefix "avalanche_snowman".
	// The consensus registry is passed to the executor to mimic a subset of consensus metrics.
	consensusRegistry := prometheus.NewRegistry()
	r.NoError(prefixGatherer.Register("avalanche_snowman", consensusRegistry))

	if metricsServerEnabled {
		serverAddr := startServer(tc, prefixGatherer, metricsPort)

		if metricsCollectorEnabled {
			startCollector(tc, "c-chain-reexecution", labels, serverAddr)
		}
	}

	var (
		vmDBDir      = filepath.Join(currentStateDir, "db")
		chainDataDir = filepath.Join(currentStateDir, "chain-data-dir")
	)

	log := tc.Log()
	logFields := []zap.Field{
		zap.String("runner", runnerTypeArg),
		zap.String("config", configNameArg),
		zap.String("labels", labelsArg),
		zap.Bool("metrics-server-enabled", metricsServerEnabled),
		zap.Uint64("metrics-server-port", metricsPort),
		zap.Bool("metrics-collector-enabled", metricsCollectorEnabled),
		zap.String("block-dir", blockDir),
		zap.String("vm-db-dir", vmDBDir),
		zap.String("chain-data-dir", chainDataDir),
		zap.Uint64("start-block", startBlock),
		zap.Uint64("end-block", endBlock),
		zap.Int("chan-size", chanSize),
	}

	if pprofDirArg != "" {
		p := profiler.New(pprofDirArg)
		r.NoError(p.StartCPUProfiler())
		defer func() {
			r.NoError(p.StopCPUProfiler())
			r.NoError(p.MemoryProfile())
			r.NoError(p.LockProfile())
		}()

		logFields = append(logFields, zap.String("pprof-dir", pprofDirArg))
	}
	log.Info("re-executing block range with params", logFields...)

	blockChan, err := reexecute.CreateBlockChanFromLevelDB(tc, blockDir, startBlock, endBlock, chanSize)
	r.NoError(err)

	dbLogger := tests.NewDefaultLogger("db")
	dbRegistry, err := metrics.MakeAndRegister(
		prefixGatherer,
		metric.AppendNamespace(constants.PlatformName, "db"),
	)
	r.NoError(err)
	db, err := leveldb.New(vmDBDir, nil, dbLogger, dbRegistry)
	r.NoError(err)
	meterDBRegistry, err := metrics.MakeAndRegister(
		prefixGatherer,
		metric.AppendNamespace(constants.PlatformName, "meterdb"),
	)
	r.NoError(err)
	db, err = meterdb.New(meterDBRegistry, db)
	r.NoError(err)
	defer func() {
		log.Info("shutting down DB")
		r.NoError(db.Close())
	}()

	vm, err := reexecute.NewMainnetCChainVM(
		ctx,
		db,
		chainDataDir,
		configBytes,
		vmMultiGatherer,
		meterVMRegistry,
	)
	r.NoError(err)
	defer func() {
		log.Info("shutting down VM")
		r.NoError(vm.Shutdown(ctx))
	}()

	config := vmExecutorConfig{
		Log:              tests.NewDefaultLogger("vm-executor"),
		Registry:         consensusRegistry,
		ExecutionTimeout: executionTimeout,
		StartBlock:       startBlock,
		EndBlock:         endBlock,
	}
	executor, err := newVMExecutor(vm, config)
	r.NoError(err)

	if opLatencyOutputFileArg != "" {
		stopOpLatencyProfiling, afterBlock, err := startOpLatencyProfiling(log, opLatencyOutputFileArg)
		r.NoError(err)
		executor.afterBlock = afterBlock
		// Deferred so that a run that fails part-way still writes the last
		// block it recorded.
		defer func() {
			r.NoError(stopOpLatencyProfiling())
		}()
	}

	start := time.Now()
	r.NoError(executor.executeSequence(ctx, blockChan))
	elapsed := time.Since(start)

	benchmarkTool := newBenchmarkTool(benchmarkName)
	getTopLevelMetrics(tc, benchmarkTool, prefixGatherer, elapsed) // Report the desired top-level metrics

	benchmarkTool.logResults(log)
	if len(benchmarkOutputFile) != 0 {
		r.NoError(benchmarkTool.saveToFile(benchmarkOutputFile))
	}
}

type vmExecutorConfig struct {
	Log logging.Logger
	// Registry is the registry to register the metrics with.
	Registry prometheus.Registerer
	// ExecutionTimeout is the maximum timeout to continue executing blocks.
	// If 0, no timeout is applied. If non-zero, the executor will exit early
	// WITHOUT error after hitting the timeout.
	// This is useful to provide consistent duration benchmarks.
	ExecutionTimeout time.Duration

	// [StartBlock, EndBlock] defines the range (inclusive) of blocks to execute.
	StartBlock, EndBlock uint64
}

type vmExecutor struct {
	config     vmExecutorConfig
	vm         block.ChainVM
	metrics    *consensusMetrics
	etaTracker *timer.EtaTracker
	// afterBlock, if not nil, is called after each block is accepted.
	afterBlock func() error
}

func newVMExecutor(vm block.ChainVM, config vmExecutorConfig) (*vmExecutor, error) {
	metrics, err := newConsensusMetrics(config.Registry)
	if err != nil {
		return nil, fmt.Errorf("failed to create consensus metrics: %w", err)
	}

	return &vmExecutor{
		vm:      vm,
		metrics: metrics,
		config:  config,
		// ETA tracker uses a 10-sample moving window to smooth rate estimates,
		// and a 1.2 slowdown factor to slightly pad ETA early in the run,
		// tapering to 1.0 as progress approaches 100%.
		etaTracker: timer.NewEtaTracker(10, 1.2),
	}, nil
}

func (e *vmExecutor) execute(ctx context.Context, blockBytes []byte) error {
	blk, err := e.vm.ParseBlock(ctx, blockBytes)
	if err != nil {
		return fmt.Errorf("failed to parse block: %w", err)
	}
	if err := blk.Verify(ctx); err != nil {
		return fmt.Errorf("failed to verify block %s at height %d: %w", blk.ID(), blk.Height(), err)
	}

	if err := blk.Accept(ctx); err != nil {
		return fmt.Errorf("failed to accept block %s at height %d: %w", blk.ID(), blk.Height(), err)
	}
	e.metrics.lastAcceptedHeight.Set(float64(blk.Height()))

	return nil
}

func (e *vmExecutor) executeSequence(ctx context.Context, blkChan <-chan reexecute.BlockResult) error {
	cpuProfile, err := startCPUProfileFromEnv()
	if err != nil {
		return fmt.Errorf("failed to start env CPU profile: %w", err)
	}
	if cpuProfile != nil {
		defer func() {
			pprof.StopCPUProfile()
			if err := cpuProfile.Close(); err != nil {
				e.config.Log.Error("failed to close env CPU profile", zap.Error(err))
			}
		}()
	}

	blkID, err := e.vm.LastAccepted(ctx)
	if err != nil {
		return fmt.Errorf("failed to get last accepted block: %w", err)
	}
	blk, err := e.vm.GetBlock(ctx, blkID)
	if err != nil {
		return fmt.Errorf("failed to get last accepted block by blkID %s: %w", blkID, err)
	}

	start := time.Now()
	e.config.Log.Info("last accepted block",
		zap.Stringer("blkID", blkID),
		zap.Uint64("height", blk.Height()),
	)

	// Initialize ETA tracking with a baseline sample at 0 progress
	totalWork := e.config.EndBlock - e.config.StartBlock
	e.etaTracker.AddSample(0, totalWork, start)

	if e.config.ExecutionTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, e.config.ExecutionTimeout)
		defer cancel()
	}

	for blkResult := range blkChan {
		if blkResult.Err != nil {
			return blkResult.Err
		}

		if blkResult.Height%1000 == 0 {
			completed := blkResult.Height - e.config.StartBlock
			etaPtr, progressPercentage := e.etaTracker.AddSample(completed, totalWork, time.Now())
			if etaPtr != nil {
				e.config.Log.Info("executing block",
					zap.Uint64("height", blkResult.Height),
					zap.Float64("progress_pct", progressPercentage),
					zap.Duration("eta", *etaPtr),
				)
			} else {
				e.config.Log.Info("executing block",
					zap.Uint64("height", blkResult.Height),
					zap.Float64("progress_pct", progressPercentage),
				)
			}
		}
		// Install the per-block schedule (if one was stored by a
		// schedule-emitting policy) so the prebuilt-schedule executor
		// factory can pick it up via takeCurrentSchedule. When the VM is
		// configured with a non-prebuilt executor the factory never calls
		// takeCurrentSchedule, so installing here is a no-op. When the VM
		// is configured as prebuilt and ScheduleBytes is nil, the factory
		// errors out — see Missing Schedule Handling in
		// doc/reexecute_with_prebuilt_schedule_design.md.
		if blkResult.ScheduleBytes != nil {
			schedule, err := reexecute.DecodeSchedule(blkResult.ScheduleBytes)
			if err != nil {
				return fmt.Errorf("decode schedule at height %d: %w", blkResult.Height, err)
			}
			blockexecutor.SetCurrentSchedule(schedule)
		}
		// Likewise for the per-block dependency DAG (pack -emit-dag) the
		// informed executor factory pops via takeCurrentDependencyDAG; a
		// no-op for every other executor, and a missing DAG under the
		// informed executor errors out at the factory naming the height.
		if blkResult.DAGBytes != nil {
			dag, err := reexecute.DecodeDependencyDAG(blkResult.DAGBytes)
			if err != nil {
				return fmt.Errorf("decode dependency DAG at height %d: %w", blkResult.Height, err)
			}
			blockexecutor.SetCurrentDependencyDAG(dag)
		}
		if err := e.execute(ctx, blkResult.BlockBytes); err != nil {
			return err
		}
		// Between blocks, so that nothing it does overlaps the execution that
		// is being profiled.
		if e.afterBlock != nil {
			if err := e.afterBlock(); err != nil {
				return fmt.Errorf("after block at height %d: %w", blkResult.Height, err)
			}
		}

		if err := ctx.Err(); err != nil {
			e.config.Log.Info("exiting early due to context timeout",
				zap.Duration("elapsed", time.Since(start)),
				zap.Duration("execution-timeout", e.config.ExecutionTimeout),
				zap.Error(ctx.Err()),
			)
			return nil
		}
	}
	e.config.Log.Info("finished executing sequence")

	return nil
}

type consensusMetrics struct {
	lastAcceptedHeight prometheus.Gauge
}

// newConsensusMetrics creates a subset of the metrics from snowman consensus
// [engine](../../snow/engine/snowman/metrics.go).
//
// The registry passed in is expected to be registered with the prefix
// "avalanche_snowman" and the chain label (ex. chain="C") that would be handled
// by the[chain manager](../../../chains/manager.go).
func newConsensusMetrics(registry prometheus.Registerer) (*consensusMetrics, error) {
	m := &consensusMetrics{
		lastAcceptedHeight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "last_accepted_height",
			Help: "last height accepted",
		}),
	}
	if err := registry.Register(m.lastAcceptedHeight); err != nil {
		return nil, fmt.Errorf("failed to register last accepted height metric: %w", err)
	}
	return m, nil
}

// startServer starts a Prometheus server for the provided gatherer and returns
// the server address.
func startServer(
	tc tests.TestContext,
	gatherer prometheus.Gatherer,
	port uint64,
) string {
	r := require.New(tc)

	server, err := tests.NewPrometheusServerWithPort(gatherer, port)
	r.NoError(err)

	tc.Log().Info("metrics endpoint available",
		zap.String("url", fmt.Sprintf("http://%s/ext/metrics", server.Address())),
	)

	tc.DeferCleanup(func() {
		r.NoError(server.Stop())
	})

	return server.Address()
}

// startCollector starts a Prometheus collector configured to scrape the server
// listening on serverAddr. startCollector also attaches the provided labels +
// Github labels if available to the collected metrics.
func startCollector(tc tests.TestContext, name string, labels map[string]string, serverAddr string) {
	r := require.New(tc)

	logger := tests.NewDefaultLogger("prometheus")
	r.NoError(tmpnet.StartPrometheus(tc.DefaultContext(), logger))

	var sdConfigFilePath string
	tc.DeferCleanup(func() {
		// Ensure a final metrics scrape.
		// This default delay is set above the default scrape interval used by StartPrometheus.
		time.Sleep(tmpnet.NetworkShutdownDelay)

		r.NoError(func() error {
			if sdConfigFilePath != "" {
				return os.Remove(sdConfigFilePath)
			}
			return nil
		}(),
		)

		r.NoError(tmpnet.CheckMetricsExist(tc.DefaultContext(), logger, networkUUID))
	})

	sdConfigFilePath, err := tmpnet.WritePrometheusSDConfig(name, tmpnet.SDConfig{
		Targets: []string{serverAddr},
		Labels:  labels,
	}, true /* withGitHubLabels */)
	r.NoError(err)

	var (
		dashboardPath = "d/Gl1I20mnk/c-chain"
		grafanaURI    = tmpnet.DefaultBaseGrafanaURI + dashboardPath
		startTime     = strconv.FormatInt(time.Now().UnixMilli(), 10)
	)

	tc.Log().Info("metrics available via grafana",
		zap.String(
			"url",
			tmpnet.NewGrafanaURI(networkUUID, startTime, "", grafanaURI),
		),
	)
}

// benchmarkResult represents a single benchmark measurement.
type benchmarkResult struct {
	Name  string `json:"name"`
	Value string `json:"value"`
	Unit  string `json:"unit"`
}

// benchmarkTool collects and manages benchmark results for a named benchmark.
// It allows adding multiple results and saving them to a file in JSON format.
type benchmarkTool struct {
	name    string
	results []benchmarkResult
}

// newBenchmarkTool creates a new benchmarkTool instance with the given name.
// The name is used as the base name for all results collected by this tool.
// When results are added, the unit is appended to this base name.
func newBenchmarkTool(name string) *benchmarkTool {
	return &benchmarkTool{
		name:    name,
		results: make([]benchmarkResult, 0),
	}
}

// addResult adds a new benchmark result with the given value and unit.
// The result name is constructed by appending the unit to the benchmark name.
// Calling `addResult` is analogous to calling `b.ReportMetric()`.
func (b *benchmarkTool) addResult(value float64, unit string) {
	result := benchmarkResult{
		Name:  fmt.Sprintf("%s - %s", b.name, unit),
		Value: strconv.FormatFloat(value, 'f', -1, 64),
		Unit:  unit,
	}
	b.results = append(b.results, result)
}

// saveToFile writes all collected benchmark results to a JSON file at the
// specified path. The output is formatted with indentation for readability.
// Returns an error if marshaling or file writing fails.
func (b *benchmarkTool) saveToFile(path string) error {
	output, err := json.MarshalIndent(b.results, "", "  ")
	if err != nil {
		return err
	}

	return os.WriteFile(path, output, perms.ReadWrite)
}

// logResults logs all collected benchmark results using the provided logger.
func (b *benchmarkTool) logResults(log logging.Logger) {
	for _, r := range b.results {
		result := fmt.Sprintf("%s %s", r.Value, r.Unit)
		log.Info(b.name, zap.String("result", result))
	}
}

// parseCustomLabels parses a comma-separated list of key-value pairs into a map
// of custom labels.
func parseCustomLabels(labelsStr string) (map[string]string, error) {
	labels := make(map[string]string)
	if labelsStr == "" {
		return labels, nil
	}
	for i, label := range strings.Split(labelsStr, ",") {
		parts := strings.SplitN(label, "=", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("invalid label format at index %d: %q (expected key=value)", i, label)
		}
		labels[parts[0]] = parts[1]
	}
	return labels, nil
}
