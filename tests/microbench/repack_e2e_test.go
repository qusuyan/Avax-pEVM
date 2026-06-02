package microbench

import (
	"crypto/ecdsa"
	"fmt"
	"math/big"
	"math/rand/v2"
	"os"
	"strings"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/consensus/dummy"
	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	cparams "github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/upgrade/ap3"
	"github.com/ava-labs/avalanchego/tests/microbench/contracts"
	"github.com/ava-labs/avalanchego/tests/repack"
	"github.com/ava-labs/avalanchego/vms/evm/sync/customrawdb"
	"github.com/ava-labs/libevm/accounts/abi"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/crypto"
)

// repackTxGasLimit returns a per-transaction gas limit as a tight linear
// function of the key count for each operation: limit = baseGas + perKeyGas*k.
// The coefficients are empirical upper bounds on the real cost measured against
// BenchmarkStorage (TestRepackTxGasLimitCoversActualGas), assuming every slot
// access is cold and distinct — i.e. ignoring the gas saved when a tx touches
// the same key more than once, which only ever lowers the real cost. Slot IDs
// are treated as 2-byte calldata values, covering the benchmark's key space
// (NumKeys <= 65536).
//
// Keeping the limit within a couple percent of the real cost matters because
// admission gates on the gas *limit*, not the gas used (executorCore.commitTx
// in runtime_state.go, findGap in cross_worker_conflict_policy.go): slack in
// the limit is dead space in every per-worker gas budget.
func repackTxGasLimit(op OperationType, keysPerTx int) uint64 {
	const baseGas = 22_500 // intrinsic tx (21_000) + calldata/dispatch framing
	var perKeyGas uint64
	switch op {
	case ReadOnly:
		perKeyGas = 2_700 // cold SLOAD + per-slot loop/calldata
	case WriteOnly:
		perKeyGas = 22_500 // cold SSTORE (zero -> non-zero) + keccak/loop
	case ReadWrite:
		perKeyGas = 22_700 // cold SLOAD warms slot, then SSTORE-set + 2x keccak
	}
	return baseGas + perKeyGas*uint64(keysPerTx)
}

// Packing policies recognized by newRepackE2EPolicy.
const (
	packingPolicySequentialFill = "sequential_fill"
	packingPolicyCrossWorker    = "cross_worker"
)

// repackWorkerCounts is the worker sweep for the parallel executors
// (sequential-validation, block-stm, deterministic-prebuilt). It mirrors the
// worker counts used by BenchmarkParallelEVM in benchmark_test.go.
var repackWorkerCounts = []int{1, 2, 4, 6, 8}

type repackE2EConfig struct {
	NumContracts int
	ZipfS        float64
	NumKeys      int
	KeysPerTx    int
	NumTxns      int
	Operation    OperationType
	NumWorkers   int
	ExecutorType string
	TxnStateType string
	StateScheme  string
	GasLimit     uint64
	// PackingPolicy selects the repack policy used to build the chain:
	// "sequential_fill" (single-worker baseline packing, no schedule) or
	// "cross_worker" (conflict-aware cross-worker packing that emits a
	// per-block schedule consumed by the deterministic-prebuilt executor).
	PackingPolicy string
}

func (c repackE2EConfig) gasLimit() uint64 {
	if c.GasLimit == 0 {
		return defaultGasLimit
	}
	return c.GasLimit
}

type repackExecutorCase struct {
	name string
	cfg  repackE2EConfig
}

// BenchmarkRepackEndToEndMicrobench packs a synthetic transaction stream into
// blocks via the repack builder and re-executes the emitted chain under each
// executor of interest. All parallel executors use DeltaTxnState. Two packing
// policies are exercised:
//
//   - "seqfill": the single-worker sequential_fill baseline packing (no
//     schedule).
//   - "crossworker": the conflict-aware cross_worker packing, which emits a
//     per-block schedule.
//
// Executor × packing combinations:
//
//   - serial (native sequential): seqfill only.
//   - sequential-validation, block-stm: BOTH packings. The crossworker variants
//     run the cross_worker-packed blocks but ignore the emitted schedule, so
//     they baseline what a general executor does on the same blocks the
//     prebuilt executor consumes.
//   - deterministic-prebuilt: crossworker only; it installs and follows the
//     emitted schedule.
//
// The parallel executors are swept across repackWorkerCounts; the cross_worker
// packing depends on the worker count, so it is rebuilt per w.
//
// Sub-benchmark naming:
//
//	BenchmarkRepackEndToEndMicrobench/{executor}/numkeys_{k}/zipf_{z}/op_{op}
//
// The workload axes mirror BenchmarkParallelEVM (benchmark_test.go): WriteOnly
// operations (reads never conflict), swept over contract skew (ZipfS) and
// key-space size (NumKeys), which together set the conflict rate. txsPerBlock
// is not an axis here because the repack policy, not the config, decides how
// transactions are packed into blocks.
func BenchmarkRepackEndToEndMicrobench(b *testing.B) {
	zipfSVals := []float64{0.0, 0.5, 1.0, 1.5, 2.0}
	numKeysVals := []int{1, 1000}

	for _, nk := range numKeysVals {
		for _, zs := range zipfSVals {
			workload := repackE2EConfig{
				NumContracts: 10_000,
				ZipfS:        zs,
				NumKeys:      nk,
				KeysPerTx:    5,
				NumTxns:      20_000,
				Operation:    WriteOnly,
				TxnStateType: parallel.TxnStateTypeDelta,
				StateScheme:  customrawdb.FirewoodScheme,
				GasLimit:     defaultGasLimit,
			}
			workloadName := fmt.Sprintf("numkeys_%d/zipf_%.1f/op_write", nk, zs)

			for _, exec := range repackExecutorCases(workload) {
				exec := exec
				b.Run(exec.name+"/"+workloadName, func(b *testing.B) {
					runRepackE2EBenchmark(b, exec.cfg)
				})
			}
		}
	}
}

// repackExecutorCases expands a workload into the executor scenarios under
// test: native serial plus the worker-swept parallel executors, each named with
// its executor, DeltaTxnState, packing policy, and worker count.
func repackExecutorCases(workload repackE2EConfig) []repackExecutorCase {
	// Per worker count: sequential-validate and block-stm on both packings,
	// plus deterministic-prebuilt on cross_worker.
	execSpecs := []struct {
		name    string
		typ     string
		packing string
	}{
		{"sequential-validate", blockexecutor.ExecutorTypeSequentialValidate, packingPolicySequentialFill},
		{"sequential-validate", blockexecutor.ExecutorTypeSequentialValidate, packingPolicyCrossWorker},
		{"block-stm", blockexecutor.ExecutorTypeBlockSTM, packingPolicySequentialFill},
		{"block-stm", blockexecutor.ExecutorTypeBlockSTM, packingPolicyCrossWorker},
		{"deterministic-prebuilt", blockexecutor.ExecutorTypeDeterministicPrebuilt, packingPolicyCrossWorker},
	}

	cases := make([]repackExecutorCase, 0, 1+len(execSpecs)*len(repackWorkerCounts))

	// serial: native sequential executor (vm.Config{}); no parallel txn state.
	// Uses the single-worker sequential_fill packing.
	serialCfg := workload
	serialCfg.PackingPolicy = packingPolicySequentialFill
	cases = append(cases, repackExecutorCase{"serial", serialCfg})

	for _, w := range repackWorkerCounts {
		for _, spec := range execSpecs {
			cfg := workload
			cfg.PackingPolicy = spec.packing
			cfg.NumWorkers = w
			cfg.ExecutorType = spec.typ
			cases = append(cases, repackExecutorCase{
				fmt.Sprintf("%s_delta_%s_w%d", spec.name, packingTag(spec.packing), w), cfg,
			})
		}
	}

	return cases
}

func runRepackE2EBenchmark(b *testing.B, cfg repackE2EConfig) {
	b.Helper()

	setup, schedules := newRepackE2ESetup(b, cfg, rand.New(rand.NewPCG(42, 0)))
	vmCfg := buildRepackVMConfig(cfg)
	prebuilt := cfg.ExecutorType == blockexecutor.ExecutorTypeDeterministicPrebuilt

	if prebuilt {
		// The prebuilt executor consumes the schedule installed via the
		// package-level SetCurrentSchedule before each block insert. Save and
		// restore any schedule another test in this binary may have installed.
		prev := blockexecutor.SetCurrentSchedule(nil)
		defer blockexecutor.SetCurrentSchedule(prev)
	}

	b.StopTimer()
	b.ResetTimer()

	totalBenchmarkTxs := countRepackE2ETransactions(setup.BenchmarkBlocks)

	// Block utilization of the repacked blocks: how full each emitted block is
	// relative to the policy's per-block gas budget (cfg.gasLimit()), plus the
	// average transaction count per block. These are properties of the packing
	// (constant across iterations); low gas utilization means the policy could
	// not fill blocks — e.g. conflicts forcing transactions onto separate blocks.
	numBenchmarkBlocks := len(setup.BenchmarkBlocks)
	var totalBenchmarkGas uint64
	for _, blk := range setup.BenchmarkBlocks {
		totalBenchmarkGas += blk.GasUsed()
	}

	for i := 0; i < b.N; i++ {
		chainDataDir := setup.ChainDataDir(i)
		chain, err := core.NewBlockChain(
			rawdb.NewMemoryDatabase(), setup.NewCacheConfig(i), setup.Gspec,
			dummy.NewCoinbaseFaker(), vmCfg, common.Hash{}, false,
		)
		if err != nil {
			b.Fatalf("NewBlockChain iter %d: %v", i, err)
		}
		if err := insertRepackBlocks(chain, setup.DeployBlocks, nil, prebuilt); err != nil {
			chain.Stop()
			b.Fatalf("InsertChain deploy iter %d: %v", i, err)
		}

		core.ClearStats()
		b.StartTimer()
		if err := insertRepackBlocks(chain, setup.BenchmarkBlocks, schedules, prebuilt); err != nil {
			b.StopTimer()
			chain.Stop()
			b.Fatalf("InsertChain benchmark iter %d: %v", i, err)
		}
		b.StopTimer()

		// Every repacked transaction must have executed successfully: a reverted
		// or out-of-gas receipt would silently invalidate the measurement (and
		// signals the derived gas limit is too tight). InsertChain validates
		// state/receipt roots but accepts blocks containing failed txs.
		if err := checkRepackReceiptsSuccessful(chain, setup.BenchmarkBlocks); err != nil {
			chain.Stop()
			b.Fatalf("benchmark iter %d: %v", i, err)
		}

		execTime, validationTime, commitTime, reexec, firstExecutionTime, reexecutionTime, reexecutionFirstExecTime, firstExecutionFinishTime, parallelReaderTime, readSetValidationTime, writeSetCommitTime, firstExecutionGasRatio, readSetValidationGasRatio, reexecutionGasRatio, writeSetCommitGasRatio := core.ReportStats()
		b.ReportMetric(float64(execTime)/1e6, "execTimeMs")
		b.ReportMetric(float64(validationTime)/1e6, "validationTimeMs")
		b.ReportMetric(float64(commitTime)/1e6, "commitTimeMs")
		b.ReportMetric(float64(reexec), "reexec")
		if numBenchmarkBlocks > 0 {
			b.ReportMetric(float64(numBenchmarkBlocks), "blocks")
			b.ReportMetric(float64(totalBenchmarkTxs)/float64(numBenchmarkBlocks), "txsPerBlock")
			b.ReportMetric(100*float64(totalBenchmarkGas)/(float64(numBenchmarkBlocks)*float64(cfg.gasLimit())), "blockGasUtilPct")
		}
		if totalBenchmarkTxs > 0 {
			totalTxs := float64(totalBenchmarkTxs)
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

// insertRepackBlocks inserts a slice of repacked blocks. For the prebuilt
// executor each block is inserted individually, with its schedule installed
// first; blocks that carry no policy schedule (deploy blocks, passed with a nil
// schedules slice) get a trivial single-worker sequential schedule. All other
// executors insert the blocks in a single bulk InsertChain call.
func insertRepackBlocks(chain *core.BlockChain, blocks []*types.Block, schedules []*blockexecutor.Schedule, prebuilt bool) error {
	if !prebuilt {
		_, err := chain.InsertChain(blocks)
		return err
	}
	for i, block := range blocks {
		if schedules != nil {
			blockexecutor.SetCurrentSchedule(schedules[i])
		} else {
			blockexecutor.SetCurrentSchedule(sequentialScheduleForBlock(block))
		}
		if _, err := chain.InsertChain([]*types.Block{block}); err != nil {
			return fmt.Errorf("insert block %d (height %d): %w", i, block.NumberU64(), err)
		}
	}
	return nil
}

// checkRepackReceiptsSuccessful verifies that every transaction in the given
// blocks produced a successful receipt. It returns an error naming the first
// missing or unsuccessful receipt.
func checkRepackReceiptsSuccessful(chain *core.BlockChain, blocks []*types.Block) error {
	for _, block := range blocks {
		receipts := chain.GetReceiptsByHash(block.Hash())
		if len(receipts) != block.Transactions().Len() {
			return fmt.Errorf("block %d: expected %d receipts, got %d", block.NumberU64(), block.Transactions().Len(), len(receipts))
		}
		for _, receipt := range receipts {
			if receipt.Status != types.ReceiptStatusSuccessful {
				return fmt.Errorf("block %d tx %s: unsuccessful execution (receipt status %d)", block.NumberU64(), receipt.TxHash, receipt.Status)
			}
		}
	}
	return nil
}

// buildRepackVMConfig returns the vm.Config for the requested executor. A zero
// worker count selects the native serial executor (vm.Config{}); otherwise the
// parallel block-executor framework is used with DeltaTxnState (or whatever
// TxnStateType the config requests).
func buildRepackVMConfig(cfg repackE2EConfig) vm.Config {
	if cfg.NumWorkers == 0 {
		return vm.Config{} // native serial executor
	}
	var factory blockexecutor.Factory
	switch cfg.ExecutorType {
	case blockexecutor.ExecutorTypeSequentialValidate:
		factory = blockexecutor.Factory(blockexecutor.NewSequentialValidateExecutorFactory)
	case blockexecutor.ExecutorTypeBlockSTM:
		factory = blockexecutor.Factory(blockexecutor.NewBlockSTMExecutorFactory)
	case blockexecutor.ExecutorTypeDeterministicPrebuilt:
		factory = blockexecutor.Factory(blockexecutor.NewDeterministicPrebuiltExecutorFactory)
	default:
		panic(fmt.Sprintf("unsupported repack executor type %q", cfg.ExecutorType))
	}
	return vm.Config{
		ParallelExecutionType:    factory,
		ParallelExecutionWorkers: cfg.NumWorkers,
		ParallelTxnStateType:     parallel.TxnStateFactoryByType(cfg.TxnStateType),
	}
}

// newRepackE2ESetup builds the genesis, deploys the contracts, and packs a
// synthetic WriteOnly/ReadOnly transaction stream into a chain of repacked
// blocks using the configured policy. It returns the setup plus the per-block
// schedules emitted by the policy (parallel to BenchmarkBlocks); for
// schedule-less policies (sequential_fill) every schedule entry is nil.
func newRepackE2ESetup(tb testing.TB, cfg repackE2EConfig, rng *rand.Rand) (*Setup, []*blockexecutor.Schedule) {
	tb.Helper()
	if cfg.NumContracts <= 0 {
		tb.Fatalf("NumContracts must be positive, got %d", cfg.NumContracts)
	}
	if cfg.NumTxns <= 0 {
		tb.Fatalf("NumTxns must be positive, got %d", cfg.NumTxns)
	}

	numAllKeys := cfg.NumContracts + cfg.NumTxns
	keys := make([]*ecdsa.PrivateKey, numAllKeys)
	for i := range keys {
		var err error
		keys[i], err = crypto.GenerateKey()
		if err != nil {
			tb.Fatalf("generate key %d: %v", i, err)
		}
	}
	deployerKeys := keys[:cfg.NumContracts]
	senderKeys := keys[cfg.NumContracts:]

	contractAddrs := make([]common.Address, cfg.NumContracts)
	for i, dk := range deployerKeys {
		contractAddrs[i] = crypto.CreateAddress(crypto.PubkeyToAddress(dk.PublicKey), 0)
	}

	alloc := make(types.GenesisAlloc, numAllKeys)
	funds := new(big.Int).Mul(big.NewInt(1000), big.NewInt(cparams.Ether))
	for _, k := range keys {
		alloc[crypto.PubkeyToAddress(k.PublicKey)] = types.Account{Balance: new(big.Int).Set(funds)}
	}

	gspec := &core.Genesis{
		Config:   cparams.TestChainConfig,
		Alloc:    alloc,
		GasLimit: cfg.gasLimit(),
		BaseFee:  big.NewInt(ap3.InitialBaseFee),
	}
	parsedABI, err := abi.JSON(strings.NewReader(contracts.BenchmarkStorageMetaData.ABI))
	if err != nil {
		tb.Fatalf("parse ABI: %v", err)
	}

	engine := dummy.NewCoinbaseFaker()
	signer := types.LatestSigner(gspec.Config)
	gasPrice := new(big.Int).Mul(big.NewInt(1000), big.NewInt(ap3.InitialBaseFee))
	bytecode := common.FromHex(contracts.BenchmarkStorageMetaData.Bin)
	callCfg := Config{Operation: cfg.Operation}

	contractSampler := newZipfSampler(cfg.ZipfS, cfg.NumContracts)
	contractPlan := make([]int, cfg.NumTxns)
	keyPlan := make([][]int, cfg.NumTxns)
	for tx := range contractPlan {
		contractPlan[tx] = contractSampler.sample(rng)
		keyPlan[tx] = sampleKeys(rng, cfg.NumKeys, cfg.KeysPerTx)
	}

	contractDeployPerBlock := 30
	numContractBlocks := (cfg.NumContracts + contractDeployPerBlock - 1) / contractDeployPerBlock
	_, deployBlocks, _, genErr := core.GenerateChainWithGenesis(gspec, engine, numContractBlocks, 60,
		func(blockIdx int, bg *core.BlockGen) {
			for i := 0; i < contractDeployPerBlock && blockIdx*contractDeployPerBlock+i < cfg.NumContracts; i++ {
				contractIdx := blockIdx*contractDeployPerBlock + i
				tx, signErr := types.SignTx(
					types.NewContractCreation(0, common.Big0, 500_000, gasPrice, bytecode),
					signer, deployerKeys[contractIdx],
				)
				if signErr != nil {
					panic(signErr)
				}
				bg.AddTx(tx)
			}
		},
	)
	if genErr != nil {
		tb.Fatalf("GenerateChainWithGenesis: %v", genErr)
	}

	setupChain, err := core.NewBlockChain(rawdb.NewMemoryDatabase(), core.DefaultCacheConfig, gspec, engine, vm.Config{}, common.Hash{}, false)
	if err != nil {
		tb.Fatalf("NewBlockChain for repack setup: %v", err)
	}
	defer setupChain.Stop()
	if len(deployBlocks) > 0 {
		if _, err := setupChain.InsertChain(deployBlocks); err != nil {
			tb.Fatalf("InsertChain deploy during repack setup: %v", err)
		}
		for _, block := range deployBlocks {
			if err := setupChain.Accept(block); err != nil {
				tb.Fatalf("accept deploy block %d during repack setup: %v", block.NumberU64(), err)
			}
		}
	}

	parent := gspec.ToBlock()
	if len(deployBlocks) > 0 {
		parent = deployBlocks[len(deployBlocks)-1]
	}
	policy, err := newRepackE2EPolicy(cfg)
	if err != nil {
		tb.Fatalf("new repack e2e policy: %v", err)
	}
	txnBatchBuilder, err := repack.NewChainTxnBatchBuilder(
		gspec.Config,
		setupChain,
		parent,
		engine,
		policy,
		1,
		nil,
	)
	if err != nil {
		tb.Fatalf("new chain txn batch builder: %v", err)
	}
	defer func() {
		if err := txnBatchBuilder.Close(); err != nil {
			tb.Fatalf("close chain txn batch builder: %v", err)
		}
	}()

	var (
		benchmarkBlocks []*types.Block
		schedules       []*blockexecutor.Schedule
	)
	requireSchedule := cfg.PackingPolicy == packingPolicyCrossWorker
	collect := func(emitted []*repack.EmittedBlock) {
		for _, eb := range emitted {
			if requireSchedule && eb.Schedule == nil {
				tb.Fatalf("policy %q emitted block %d without a schedule", cfg.PackingPolicy, eb.Block.NumberU64())
			}
			benchmarkBlocks = append(benchmarkBlocks, eb.Block)
			schedules = append(schedules, eb.Schedule)
		}
	}

	for txIdx := 0; txIdx < cfg.NumTxns; txIdx++ {
		calldata, err := packCalldata(parsedABI, callCfg, keyPlan[txIdx])
		if err != nil {
			tb.Fatalf("pack calldata tx %d: %v", txIdx, err)
		}
		tx, err := types.SignTx(
			types.NewTransaction(
				0, contractAddrs[contractPlan[txIdx]], common.Big1,
				repackTxGasLimit(cfg.Operation, cfg.KeysPerTx), gasPrice, calldata,
			),
			signer, senderKeys[txIdx],
		)
		if err != nil {
			tb.Fatalf("sign benchmark tx %d: %v", txIdx, err)
		}
		emitted, err := txnBatchBuilder.ProcessTx(tx, 0, uint64(txIdx))
		if err != nil {
			tb.Fatalf("repack benchmark tx %d: %v", txIdx, err)
		}
		collect(emitted)
	}
	emitted, err := txnBatchBuilder.EndTxnBatch()
	if err != nil {
		tb.Fatalf("end repack benchmark batch: %v", err)
	}
	collect(emitted)
	emitted, err = txnBatchBuilder.Finish()
	if err != nil {
		tb.Fatalf("finish txn batch builder: %v", err)
	}
	collect(emitted)

	if got, want := countRepackE2ETransactions(benchmarkBlocks), cfg.NumTxns; got != want {
		tb.Fatalf("repacked benchmark tx count mismatch: got %d want %d", got, want)
	}

	return &Setup{
		Gspec:           gspec,
		StateScheme:     cfg.StateScheme,
		TempBase:        tb.TempDir(),
		DeployBlocks:    deployBlocks,
		BenchmarkBlocks: benchmarkBlocks,
	}, schedules
}

// packingTag is the short name used for a packing policy in sub-benchmark names.
func packingTag(policy string) string {
	switch policy {
	case packingPolicySequentialFill:
		return "seqfill"
	case packingPolicyCrossWorker:
		return "crossworker"
	default:
		return policy
	}
}

func newRepackE2EPolicy(cfg repackE2EConfig) (repack.Policy, error) {
	switch cfg.PackingPolicy {
	case packingPolicySequentialFill:
		// Sequential fill is single-worker: the whole block gas limit is the
		// one queue's budget.
		return repack.NewSequentialFillPolicy(repack.Constraints{
			GasLimit:         cfg.gasLimit(),
			LookaheadBatches: 1,
		})
	case packingPolicyCrossWorker:
		workers := uint64(cfg.NumWorkers)
		if workers == 0 {
			workers = 1
		}
		perWorkerGasLimit := cfg.gasLimit() / workers
		if perWorkerGasLimit == 0 {
			perWorkerGasLimit = cfg.gasLimit()
		}
		return repack.NewCrossWorkerConflictPolicy(repack.Constraints{
			Workers:          workers,
			GasLimit:         perWorkerGasLimit,
			LookaheadBatches: 1,
		})
	default:
		return nil, fmt.Errorf("unsupported packing policy %q", cfg.PackingPolicy)
	}
}

func TestRepackE2ESetupBuildsInsertableBlocks(t *testing.T) {
	cfg := smallRepackE2EConfig()
	setup, _ := newRepackE2ESetup(t, cfg, rand.New(rand.NewPCG(1, 2)))

	if got, want := countRepackE2ETransactions(setup.BenchmarkBlocks), cfg.NumTxns; got != want {
		t.Fatalf("unexpected benchmark tx count: got %d want %d", got, want)
	}

	chain, err := core.NewBlockChain(
		rawdb.NewMemoryDatabase(),
		core.DefaultCacheConfig,
		setup.Gspec,
		dummy.NewCoinbaseFaker(),
		vm.Config{},
		common.Hash{},
		false,
	)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer chain.Stop()

	if _, err := chain.InsertChain(setup.DeployBlocks); err != nil {
		t.Fatalf("insert deploy blocks: %v", err)
	}
	if _, err := chain.InsertChain(setup.BenchmarkBlocks); err != nil {
		t.Fatalf("insert repacked benchmark blocks: %v", err)
	}
}

// TestSequentialFillPolicyChainReplaysSerially builds a chain of repacked
// blocks with the single-worker SequentialFillPolicy and then re-inserts the
// emitted deploy and benchmark blocks into a fresh chain using the default
// serial executor. The sequential policy emits no schedule, so serial replay
// is the appropriate way to validate the emitted chain. A failure here means
// the policy produced a block sequence that does not replay.
func TestSequentialFillPolicyChainReplaysSerially(t *testing.T) {
	cfg := repackE2EConfig{
		PackingPolicy: packingPolicySequentialFill,
		NumContracts:  4,
		ZipfS:         0,
		NumKeys:       16,
		KeysPerTx:     2,
		NumTxns:       120,
		Operation:     WriteOnly,
		NumWorkers:    1,
		GasLimit:      2_000_000,
	}
	setup, _ := newRepackE2ESetup(t, cfg, rand.New(rand.NewPCG(7, 8)))

	if got, want := countRepackE2ETransactions(setup.BenchmarkBlocks), cfg.NumTxns; got != want {
		t.Fatalf("unexpected benchmark tx count: got %d want %d", got, want)
	}

	chain, err := core.NewBlockChain(
		rawdb.NewMemoryDatabase(),
		core.DefaultCacheConfig,
		setup.Gspec,
		dummy.NewCoinbaseFaker(),
		vm.Config{}, // default serial executor
		common.Hash{},
		false,
	)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer chain.Stop()

	if _, err := chain.InsertChain(setup.DeployBlocks); err != nil {
		t.Fatalf("insert deploy blocks: %v", err)
	}
	if _, err := chain.InsertChain(setup.BenchmarkBlocks); err != nil {
		t.Fatalf("insert repacked benchmark blocks: %v", err)
	}

	// InsertChain already revalidates each block's state and receipts roots
	// against re-execution, so reaching here proves the chain replays. As an
	// extra guard, confirm every repacked tx re-executed successfully.
	var replayed int
	for _, block := range setup.BenchmarkBlocks {
		receipts := chain.GetReceiptsByHash(block.Hash())
		if len(receipts) != block.Transactions().Len() {
			t.Fatalf("block %d: expected %d receipts, got %d", block.NumberU64(), block.Transactions().Len(), len(receipts))
		}
		for _, receipt := range receipts {
			if receipt.Status != types.ReceiptStatusSuccessful {
				t.Fatalf("block %d tx %s: expected success, got status %d", block.NumberU64(), receipt.TxHash, receipt.Status)
			}
			replayed++
		}
	}
	if replayed != cfg.NumTxns {
		t.Fatalf("expected %d replayed receipts, got %d", cfg.NumTxns, replayed)
	}
}

func TestRepackE2ESetupUsesOneSenderPerTxn(t *testing.T) {
	cfg := smallRepackE2EConfig()
	setup, _ := newRepackE2ESetup(t, cfg, rand.New(rand.NewPCG(3, 4)))
	signer := types.LatestSigner(setup.Gspec.Config)

	senders := make(map[common.Address]struct{})
	for _, block := range setup.BenchmarkBlocks {
		for _, tx := range block.Transactions() {
			if tx.Nonce() != 0 {
				t.Fatalf("expected benchmark tx nonce 0, got %d", tx.Nonce())
			}
			sender, err := types.Sender(signer, tx)
			if err != nil {
				t.Fatalf("recover sender for %s: %v", tx.Hash(), err)
			}
			if _, exists := senders[sender]; exists {
				t.Fatalf("sender %s appears in more than one benchmark tx", sender)
			}
			senders[sender] = struct{}{}
		}
	}
	if got, want := len(senders), cfg.NumTxns; got != want {
		t.Fatalf("unexpected sender count: got %d want %d", got, want)
	}
}

func smallRepackE2EConfig() repackE2EConfig {
	return repackE2EConfig{
		PackingPolicy: packingPolicySequentialFill,
		NumContracts:  2,
		ZipfS:         0,
		NumKeys:       16,
		KeysPerTx:     2,
		NumTxns:       12,
		Operation:     WriteOnly,
		NumWorkers:    1,
		TxnStateType:  parallel.TxnStateTypeDelta,
		GasLimit:      2_000_000,
	}
}

func countRepackE2ETransactions(blocks []*types.Block) int {
	count := 0
	for _, block := range blocks {
		if block != nil {
			count += block.Transactions().Len()
		}
	}
	return count
}
