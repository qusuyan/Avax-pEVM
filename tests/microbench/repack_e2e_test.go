package microbench

import (
	"crypto/ecdsa"
	"fmt"
	"math"
	"math/big"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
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
func repackTxGasLimit(op OperationType, keysPerTx int, hashRounds int) uint64 {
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
	limit := baseGas + perKeyGas*uint64(keysPerTx)
	// ReadWrite (hashSlots) applies `hashRounds` KECCAK256 ops per key; perKeyGas
	// above covers the first round, so each extra round adds one KECCAK256 over a
	// 32-byte word plus the Yul for-loop control. Measured exactly 97 gas per
	// extra round per key against BenchmarkStorage, constant across key/round
	// counts (the loop reuses scratch memory).
	if op == ReadWrite && hashRounds > 1 {
		const perExtraRoundGas = 97
		limit += perExtraRoundGas * uint64(hashRounds-1) * uint64(keysPerTx)
	}
	return limit
}

// sampleHashRounds draws a per-transaction KECCAK round count from a geometric
// distribution with the given mean (>=1): most transactions are short and a few
// run long. mean<=1 returns 1 (no variance). The result is capped so a single
// transaction's gas (which scales with rounds AND keys) stays within ~90% of a
// worker lane budget, keeping every tx schedulable by the cross_worker policy.
func sampleHashRounds(rng *rand.Rand, mean, keysPerTx int, op OperationType) int {
	if mean <= 1 {
		return 1
	}
	p := 1.0 / float64(mean)
	k := 1 + int(math.Floor(math.Log(1.0-rng.Float64())/math.Log(1.0-p)))
	maxK := 1
	if keysPerTx > 0 {
		budget := uint64(repackPerWorkerGasLimit) * 9 / 10
		base := repackTxGasLimit(op, keysPerTx, 1)
		perRound := repackTxGasLimit(op, keysPerTx, 2) - base
		if budget > base && perRound > 0 {
			maxK = 1 + int((budget-base)/perRound)
		}
	}
	if k < 1 {
		k = 1
	} else if k > maxK {
		k = maxK
	}
	return k
}

// Packing policies recognized by newRepackE2EPolicy.
const (
	packingPolicySequentialFill = "sequential_fill"
	// cw_fillsender: the cross-worker policy with the relaxed (per-sender nonce
	// order) fill probe, resolved via repack.NewPolicyByName. Emits a per-block
	// schedule consumed by the deterministic-prebuilt executor.
	packingPolicyCrossWorkerFillSender = "cw_fillsender"
)

// repackWorkerCounts is the worker sweep for the parallel executors
// (sequential-validation, block-stm, deterministic-prebuilt). It mirrors the
// worker counts used by BenchmarkParallelEVM in benchmark_test.go.
var repackWorkerCounts = []int{1, 2, 4, 6, 8}

// repackPerWorkerGasLimit is the per-worker gas budget held fixed across the
// worker sweep. Each case's genesis/block gas limit is this value times the
// worker count (repackExecutorCases), so the per-worker lane budget stays
// constant as workers scale instead of shrinking out of a fixed block total.
// This makes the two packings emit blocks of identical total size at every
// worker count: cross_worker gives each of its w lanes exactly this budget
// (newRepackE2EPolicy divides the block total back down by w), and
// sequential_fill gives its single queue w× this budget. Set to ~one realistic
// block of gas per lane, so block totals are 20M×workers (20M at w1 up to 160M
// at w8).
const repackPerWorkerGasLimit = 20_000_000

type repackE2EConfig struct {
	NumContracts int
	ZipfS        float64
	NumKeys      int
	KeysPerTx    int
	HashRounds   int
	// Steady-state TTL-drop feeder knobs (see
	// repack/doc/batch_clock_ttl_microbench_design.md). The microbench feeds a
	// continuous stream in windows (one source batch = one block slot), drops
	// transactions that wait longer than TTL batches, and measures TargetBlocks
	// emitted blocks.
	//
	// TargetBlocks: number of measured blocks.
	// TTL: pending lifetime in batches.
	// BatchSize: transactions offered per window (the offered-load knob). When 0,
	//   it is derived as an overload of one block's capacity so TTL bites.
	TargetBlocks int
	TTL          int
	BatchSize    int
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
//   - "cwfillsender": the conflict-aware cw_fillsender cross-worker packing,
//     which emits a per-block schedule.
//
// Executor × packing combinations:
//
//   - serial (native sequential): seqfill only.
//   - sequential-validation, block-stm: BOTH packings. The cwfillsender variants
//     run the cw_fillsender-packed blocks but ignore the emitted schedule, so
//     they baseline what a general executor does on the same blocks the
//     prebuilt executor consumes.
//   - deterministic-prebuilt: cwfillsender only; it installs and follows the
//     emitted schedule.
//
// The parallel executors are swept across repackWorkerCounts; the cw_fillsender
// packing depends on the worker count, so it is rebuilt per w.
//
// Sub-benchmark naming:
//
//	BenchmarkRepackEndToEndMicrobench/{executor}/op_{op}/rounds_{r}/keys_{kpt}/numkeys_{k}/zipf_{z}
//
// The workload axes mirror BenchmarkParallelEVM (benchmark_test.go): operation
// (write = one SSTORE/key; rhw = read-hash-write, SLOAD+KECCAK256×rounds+SSTORE/key),
// hash rounds (rhw only; tunes per-key CPU cost), keys per tx, key-space size
// (NumKeys), and contract skew (ZipfS) — the latter two set the conflict rate.
// txsPerBlock is not an axis here because the repack policy, not the config,
// decides how transactions are packed into blocks.
func BenchmarkRepackEndToEndMicrobench(b *testing.B) {
	zipfSVals := []float64{0.0, 1.0, 1.5, 1.8, 2.0, 2.2}
	// 1 storage slot per contract: the contract is the conflict unit, so Zipf skew
	// of contract selection controls the conflict rate directly.
	numKeysVals := []int{1}
	keysPerTxVals := []int{5, 20, 50, 100}
	// hashRounds only matters for the rhw (hashSlots) op; write fixes it at 1.
	opVariants := []struct {
		name   string
		op     OperationType
		rounds []int
	}{
		{"write", WriteOnly, []int{1}},        // one cold SSTORE per key
		{"rhw", ReadWrite, []int{1, 50, 200}}, // read-hash-write: SLOAD + KECCAK256×rounds + SSTORE per key
	}

	for _, opv := range opVariants {
		for _, rounds := range opv.rounds {
			for _, kpt := range keysPerTxVals {
				for _, nk := range numKeysVals {
					for _, zs := range zipfSVals {
						workload := repackE2EConfig{
							NumContracts: 10_000,
							ZipfS:        zs,
							NumKeys:      nk,
							KeysPerTx:    kpt,
							HashRounds:   rounds,
							TargetBlocks: 20, // measured blocks
							TTL:          3,  // pending lifetime, in batches
							BatchSize:    0,  // 0 => derive an overload of one block
							Operation:    opv.op,
							TxnStateType: parallel.TxnStateTypeDelta,
							StateScheme:  customrawdb.FirewoodScheme,
							// GasLimit is set per case in repackExecutorCases as
							// repackPerWorkerGasLimit × worker count.
						}
						workloadName := fmt.Sprintf("op_%s/rounds_%d/keys_%d/numkeys_%d/zipf_%.1f", opv.name, rounds, kpt, nk, zs)

						for _, exec := range repackExecutorCases(workload) {
							exec := exec
							b.Run(exec.name+"/"+workloadName, func(b *testing.B) {
								runRepackE2EBenchmark(b, exec.cfg)
							})
						}
					}
				}
			}
		}
	}
}

// repackExecutorCases expands a workload into the executor scenarios under
// test: native serial plus the worker-swept parallel executors, each named with
// its executor, DeltaTxnState, packing policy, and worker count.
func repackExecutorCases(workload repackE2EConfig) []repackExecutorCase {
	// Per worker count: sequential-validate and block-stm on both the
	// sequential_fill and cw_fillsender packings, plus deterministic-prebuilt on
	// cw_fillsender (the only packing here that emits a schedule for it).
	execSpecs := []struct {
		name    string
		typ     string
		packing string
	}{
		{"sequential-validate", blockexecutor.ExecutorTypeSequentialValidate, packingPolicySequentialFill},
		{"sequential-validate", blockexecutor.ExecutorTypeSequentialValidate, packingPolicyCrossWorkerFillSender},
		{"block-stm", blockexecutor.ExecutorTypeBlockSTM, packingPolicySequentialFill},
		{"block-stm", blockexecutor.ExecutorTypeBlockSTM, packingPolicyCrossWorkerFillSender},
		{"deterministic-prebuilt", blockexecutor.ExecutorTypeDeterministicPrebuilt, packingPolicyCrossWorkerFillSender},
	}

	cases := make([]repackExecutorCase, 0, 1+len(execSpecs)*len(repackWorkerCounts))

	// serial: native sequential executor (vm.Config{}); no parallel txn state.
	// Uses the single-worker sequential_fill packing, sized as a single lane
	// (1× the per-worker gas budget) so it matches the w=1 block size.
	serialCfg := workload
	serialCfg.PackingPolicy = packingPolicySequentialFill
	serialCfg.GasLimit = repackPerWorkerGasLimit
	cases = append(cases, repackExecutorCase{"serial", serialCfg})

	for _, w := range repackWorkerCounts {
		for _, spec := range execSpecs {
			cfg := workload
			cfg.PackingPolicy = spec.packing
			cfg.NumWorkers = w
			cfg.ExecutorType = spec.typ
			// Block gas limit = per-worker budget × workers. For cross_worker
			// this gives each of the w lanes exactly repackPerWorkerGasLimit
			// (newRepackE2EPolicy divides by w); for sequential_fill the single
			// queue gets the full per_worker × w block.
			cfg.GasLimit = repackPerWorkerGasLimit * uint64(w)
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
	// (constant across iterations); low gas utilization means the policy could not
	// fill blocks — e.g. conflicts forcing transactions onto separate blocks.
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

		// Every benchmark transaction must have executed successfully: a reverted
		// or out-of-gas receipt would silently invalidate the measurement (and
		// signals the derived gas limit is too tight). InsertChain validates
		// state/receipt roots but accepts blocks containing failed txs.
		if err := checkRepackReceiptsSuccessful(chain, setup.BenchmarkBlocks); err != nil {
			chain.Stop()
			b.Fatalf("benchmark iter %d: %v", i, err)
		}

		execTime, validationTime, commitTime, reexec, firstExecutionTime, reexecutionTime, reexecutionFirstExecTime, firstExecutionFinishTime, parallelReaderTime, readSetValidationTime, writeSetCommitTime, firstExecutionGasRatio, readSetValidationGasRatio, reexecutionGasRatio, writeSetCommitGasRatio, reexecdTxnCount, reexecdLastReexecTime := core.ReportStats()
		_ = reexecutionTime          // superseded by the per-reexecuted-txn metrics below
		_ = firstExecutionFinishTime // no longer reported
		b.ReportMetric(float64(reexecdTxnCount), "reexecdTxns")
		b.ReportMetric(float64(execTime)/1e6, "execTimeMs")
		b.ReportMetric(float64(validationTime)/1e6, "validationTimeMs")
		b.ReportMetric(float64(commitTime)/1e6, "commitTimeMs")
		b.ReportMetric(float64(reexec), "reexec")
		if numBenchmarkBlocks > 0 {
			b.ReportMetric(float64(numBenchmarkBlocks), "blocks")
			b.ReportMetric(float64(totalBenchmarkTxs)/float64(numBenchmarkBlocks), "txsPerBlock")
			b.ReportMetric(100*float64(totalBenchmarkGas)/(float64(numBenchmarkBlocks)*float64(cfg.gasLimit())), "blockGasUtilPct")
			// Headline throughput: work cleared per second of EXECUTION time. This
			// project focuses on transaction execution, so the denominator is the
			// executor's execTime (the full block-processing time would add
			// validationTime + commitTime). execTime is the executor-dependent
			// number the experiment compares (§5/§8 of the TTL-drop design doc).
			if execSecs := float64(execTime) / 1e9; execSecs > 0 {
				b.ReportMetric(float64(totalBenchmarkTxs)/execSecs, "txnsPerSecExec")
				b.ReportMetric(float64(totalBenchmarkGas)/execSecs/1e6, "MgasPerSecExec")
			}
			// Intra-block parallelism of the packing (tx count / longest RAW
			// dependency chain): a property of the emitted blocks, constant across
			// iterations. Higher => more independent work per block. The full
			// per-block distribution is in ibp.csv (when IBP_CSV_DIR is set) for
			// offline analysis.
			b.ReportMetric(setup.AverageIBP, "ibpAvg")
			b.ReportMetric(setup.AggregateIBP, "ibpAgg")
			b.ReportMetric(float64(setup.MaxLongestChain), "maxDepChain")
			// Feeder diagnostics (constant across iterations): txns dropped by TTL
			// over txns fed, accumulated across the whole feed. The first few batches
			// (before pending ages to TTL) have no drops, so this slightly
			// underestimates the steady-state rate.
			b.ReportMetric(float64(setup.TxnsFed), "txnsFed")
			b.ReportMetric(float64(setup.TxnsDropped), "txnsDropped")
			if setup.TxnsFed > 0 {
				b.ReportMetric(100*float64(setup.TxnsDropped)/float64(setup.TxnsFed), "dropRatePct")
			}
		}
		if totalBenchmarkTxs > 0 {
			totalTxs := float64(totalBenchmarkTxs)
			// (1) mean first-execution latency over ALL txns.
			b.ReportMetric(float64(firstExecutionTime)/totalTxs/1e6, "firstExecTimeMs")
			b.ReportMetric(float64(readSetValidationTime)/totalTxs/1e6, "readSetValidationTimeMs")
			b.ReportMetric(float64(writeSetCommitTime)/totalTxs/1e6, "writeSetCommitTimeMs")
			b.ReportMetric(float64(parallelReaderTime)/totalTxs/1e6, "parallelReaderTimeMs")
			b.ReportMetric(firstExecutionGasRatio/totalTxs, "firstExecutionGasRatio")
			b.ReportMetric(readSetValidationGasRatio/totalTxs, "readSetValidationGasRatio")
			b.ReportMetric(writeSetCommitGasRatio/totalTxs, "writeSetCommitGasRatio")
		}
		if reexecdTxnCount > 0 {
			n := float64(reexecdTxnCount)
			// (2) mean FIRST-execution latency of txns that ended up re-executing.
			b.ReportMetric(float64(reexecutionFirstExecTime)/n/1e6, "reexecdFirstExecMs")
			// (3) mean latency of the LAST (committed) re-execution of those txns.
			b.ReportMetric(float64(reexecdLastReexecTime)/n/1e6, "reexecdLastReexecMs")
		}
		if reexec > 0 {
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
	if cfg.TargetBlocks <= 0 {
		tb.Fatalf("TargetBlocks must be positive, got %d", cfg.TargetBlocks)
	}
	if cfg.TTL <= 0 {
		tb.Fatalf("TTL must be positive, got %d", cfg.TTL)
	}

	// One block's transaction capacity. Both packings emit the same total block
	// gas (cfg.gasLimit() = per-worker budget × workers), so this bounds both.
	minGasPerTx := repackTxGasLimit(cfg.Operation, cfg.KeysPerTx, 1)
	if minGasPerTx == 0 {
		minGasPerTx = 1
	}
	maxTxnsPerBlock := int(cfg.gasLimit() / minGasPerTx)
	if maxTxnsPerBlock < 1 {
		maxTxnsPerBlock = 1
	}

	// BatchSize is the offered-load knob (txns per window): feeding more than one
	// block holds leaves a remainder that ages out via TTL. Default to a 1.5×
	// overload — enough to keep a droppable tail. The calibration sweep
	// (TestRepackE2ECalibration) showed block fullness is governed by the
	// workload's conflict structure (set by NumKeys), not by overload: genuinely
	// serial cells (NumKeys=1, high Zipf, IBP~1.7) stay gas-underfull regardless (a
	// serial chain pins one lane while the others idle), while low-conflict cells
	// fill at ~1.5×. So overload only needs to create the tail, not chase fullness.
	// REPACK_OVERLOAD overrides the factor (e.g. 3.0) for offered-load sweeps.
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		factor := 1.5
		if f := os.Getenv("REPACK_OVERLOAD"); f != "" {
			if v, err := strconv.ParseFloat(f, 64); err == nil && v > 0 {
				factor = v
			}
		}
		batchSize = int(factor * float64(maxTxnsPerBlock))
		if batchSize < 1 {
			batchSize = 1
		}
	}

	// Sender pool: a bounded set reused round-robin (with per-sender nonces). Size
	// it at 10× one block's capacity so same-sender chains are rare (usually length
	// 1) and retiring the occasional dropped sender over a bounded run does not
	// deplete the pool. Each tx's conflict footprint (read/write sets) depends only
	// on the contract+slots, not the sender, so reuse does not change the conflict
	// rate; it only introduces per-sender nonce ordering.
	const senderPoolScale = 10
	senderPoolSize := senderPoolScale * maxTxnsPerBlock
	if senderPoolSize < 1 {
		senderPoolSize = 1
	}

	numAllKeys := cfg.NumContracts + senderPoolSize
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
	// Fund senders generously: with sender reuse a pool account pays for many
	// transactions over a run, so 1e6 ether keeps even high-gas workloads from
	// exhausting a balance.
	funds := new(big.Int).Mul(big.NewInt(1_000_000), big.NewInt(cparams.Ether))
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
	callCfg := Config{Operation: cfg.Operation, HashRounds: cfg.HashRounds}

	// Per-tx contract/keys/rounds are sampled on demand in nextTx (below), not
	// pre-computed, so the feeder can produce an unbounded windowed stream.
	contractSampler := newZipfSampler(cfg.ZipfS, cfg.NumContracts)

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

	// Stream per-block IBP records to CSV (one row per emitted block, not buffered
	// in bulk) when IBP_CSV_DIR is set — a run can emit many blocks.
	var ibpCSV *repack.IBPCSVWriter
	if dir := os.Getenv("IBP_CSV_DIR"); dir != "" {
		name := fmt.Sprintf("ibp_%s_%s_op-%v_rounds-%d_keys-%d_numkeys-%d_zipf-%.1f_w%d_tb-%d_bs-%d_ttl-%d.csv",
			cfg.ExecutorType, cfg.PackingPolicy, cfg.Operation, cfg.HashRounds,
			cfg.KeysPerTx, cfg.NumKeys, cfg.ZipfS, cfg.NumWorkers, cfg.TargetBlocks, batchSize, cfg.TTL)
		w, err := repack.NewIBPCSVWriter(filepath.Join(dir, name))
		if err != nil {
			tb.Fatalf("open ibp csv: %v", err)
		}
		ibpCSV = w
		defer func() {
			if err := ibpCSV.Close(); err != nil {
				tb.Fatalf("close ibp csv: %v", err)
			}
		}()
	}

	// Steady-state TTL-drop feeding: switch the builder to per-batch emission. The
	// generator below resets a dropped sender's nonce (see reset-on-drop) so each
	// sender's emitted nonces stay a contiguous prefix.
	txnBatchBuilder.SetPerBatchEmission(uint64(cfg.TTL))

	// On-demand transaction generator over the bounded round-robin sender pool.
	// Reset-on-drop: when a sender's pending chain is evicted by TTL, its nonce is
	// rewound by the dropped count (back to its emitted count), so it keeps
	// producing a contiguous nonce prefix — valid for re-execution — and stays in
	// rotation. Senders are reused evenly and never retired, so the pool never
	// depletes and load (hence per-sender gas spend) stays balanced.
	type genSender struct {
		key       *ecdsa.PrivateKey
		nextNonce uint64
	}
	genSenders := make([]genSender, senderPoolSize)
	senderIndexByAddr := make(map[common.Address]int, senderPoolSize)
	for i := 0; i < senderPoolSize; i++ {
		k := senderKeys[i]
		genSenders[i] = genSender{key: k}
		senderIndexByAddr[crypto.PubkeyToAddress(k.PublicKey)] = i
	}
	txnsDropped := 0
	txnBatchBuilder.SetOnDrop(func(sender common.Address, nonce uint64) {
		// Rewind the sender to its lowest dropped nonce (its next valid nonce) so
		// it regenerates from there; the rewound span is the dropped count.
		if idx, ok := senderIndexByAddr[sender]; ok {
			s := &genSenders[idx]
			if nonce <= s.nextNonce {
				txnsDropped += int(s.nextNonce - nonce)
				s.nextNonce = nonce
			}
		}
	})

	cursor := 0
	var seqCounter uint64
	// nextTx samples a transaction for the next round-robin sender.
	nextTx := func() (tx *types.Transaction, seq uint64) {
		s := &genSenders[cursor]
		cursor = (cursor + 1) % len(genSenders)
		contractIdx := contractSampler.sample(rng)
		keyIDs := sampleKeys(rng, cfg.NumKeys, cfg.KeysPerTx)
		rounds := cfg.HashRounds
		if cfg.Operation == ReadWrite {
			// Per-tx KECCAK rounds from a geometric distribution (mean HashRounds):
			// most txns short, a few long — realistic execution-time variance.
			rounds = sampleHashRounds(rng, cfg.HashRounds, cfg.KeysPerTx, cfg.Operation)
		}
		callCfg.HashRounds = rounds
		calldata, cdErr := packCalldata(parsedABI, callCfg, keyIDs)
		if cdErr != nil {
			tb.Fatalf("pack calldata: %v", cdErr)
		}
		nonce := s.nextNonce
		s.nextNonce++
		signed, signErr := types.SignTx(
			types.NewTransaction(
				nonce, contractAddrs[contractIdx], common.Big1,
				repackTxGasLimit(cfg.Operation, cfg.KeysPerTx, rounds), gasPrice, calldata,
			),
			signer, s.key,
		)
		if signErr != nil {
			tb.Fatalf("sign benchmark tx: %v", signErr)
		}
		seq = seqCounter
		seqCounter++
		return signed, seq
	}

	var (
		benchmarkBlocks []*types.Block
		schedules       []*blockexecutor.Schedule
		// Per-emitted-block IBP inputs, kept so the reported aggregates can be
		// computed after the overshoot trim.
		blockTxCounts []int
		blockChains   []int
	)
	requireSchedule := cfg.PackingPolicy == packingPolicyCrossWorkerFillSender
	collect := func(emitted []*repack.EmittedBlock) {
		for _, eb := range emitted {
			if requireSchedule && eb.Schedule == nil {
				tb.Fatalf("policy %q emitted block %d without a schedule", cfg.PackingPolicy, eb.Block.NumberU64())
			}
			txCount, chain := 0, 0
			if eb.Packed != nil {
				txCount = len(eb.Packed.Txs)
				chain = eb.Packed.LongestChain
			}
			ibp := 0.0
			if chain > 0 {
				ibp = float64(txCount) / float64(chain)
			}
			// Stream every emitted block's IBP to CSV (the measured set, plus a
			// possible one-block overshoot that the trim below discards).
			if ibpCSV != nil {
				rec := repack.IBPRecord{
					Index: len(benchmarkBlocks), Height: eb.Block.NumberU64(), TxCount: txCount, LongestChain: chain, IBP: ibp,
				}
				if err := ibpCSV.Write(rec); err != nil {
					tb.Fatalf("write ibp csv row: %v", err)
				}
			}
			benchmarkBlocks = append(benchmarkBlocks, eb.Block)
			schedules = append(schedules, eb.Schedule)
			blockTxCounts = append(blockTxCounts, txCount)
			blockChains = append(blockChains, chain)
		}
	}

	// Windowed feeder: each window is one source batch (one block slot). Feed
	// BatchSize txns, then close the batch (force-emit one block + TTL drop). Stop
	// once TargetBlocks blocks have been emitted; never call Finish, so the open
	// block and remaining pending are intentionally discarded.
	target := cfg.TargetBlocks
	maxWindows := target * 100 // safety bound against a no-emit (under-load) config
	txnsFed := 0
	for window := 0; len(benchmarkBlocks) < target; window++ {
		if window >= maxWindows {
			tb.Fatalf("emitted only %d/%d blocks after %d windows — load too low to fill (batchSize=%d, maxTxnsPerBlock=%d)",
				len(benchmarkBlocks), target, window, batchSize, maxTxnsPerBlock)
		}
		for j := 0; j < batchSize; j++ {
			tx, seq := nextTx()
			emitted, procErr := txnBatchBuilder.ProcessTx(tx, uint64(window), seq)
			if procErr != nil {
				tb.Fatalf("repack benchmark tx %d: %v", seq, procErr)
			}
			txnsFed++
			collect(emitted)
		}
		emitted, endErr := txnBatchBuilder.EndTxnBatch(uint64(window))
		if endErr != nil {
			tb.Fatalf("end repack benchmark window %d: %v", window, endErr)
		}
		collect(emitted)
	}

	// Trim a possible overshoot (a boundary can emit two blocks) to exactly
	// TargetBlocks measured blocks.
	if len(benchmarkBlocks) > target {
		benchmarkBlocks = benchmarkBlocks[:target]
		schedules = schedules[:target]
		blockTxCounts = blockTxCounts[:target]
		blockChains = blockChains[:target]
	}

	var (
		ibpSum                 float64
		ibpTotalTx, ibpChainSm int
		ibpMaxChain            int
	)
	for i := range benchmarkBlocks {
		txCount, chain := blockTxCounts[i], blockChains[i]
		if chain > 0 {
			ibpSum += float64(txCount) / float64(chain)
		}
		ibpTotalTx += txCount
		ibpChainSm += chain
		if chain > ibpMaxChain {
			ibpMaxChain = chain
		}
	}
	averageIBP := 0.0
	if len(benchmarkBlocks) > 0 {
		averageIBP = ibpSum / float64(len(benchmarkBlocks))
	}
	aggregateIBP := 0.0
	if ibpChainSm > 0 {
		aggregateIBP = float64(ibpTotalTx) / float64(ibpChainSm)
	}

	return &Setup{
		Gspec:           gspec,
		StateScheme:     cfg.StateScheme,
		TempBase:        tb.TempDir(),
		DeployBlocks:    deployBlocks,
		BenchmarkBlocks: benchmarkBlocks,
		AverageIBP:      averageIBP,
		AggregateIBP:    aggregateIBP,
		MaxLongestChain: ibpMaxChain,
		TxnsFed:         txnsFed,
		TxnsEmitted:     countRepackE2ETransactions(benchmarkBlocks),
		TxnsDropped:     txnsDropped,
	}, schedules
}

// packingTag is the short name used for a packing policy in sub-benchmark names.
func packingTag(policy string) string {
	switch policy {
	case packingPolicySequentialFill:
		return "seqfill"
	case packingPolicyCrossWorkerFillSender:
		return "cwfillsender"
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
	case packingPolicyCrossWorkerFillSender:
		workers := uint64(cfg.NumWorkers)
		if workers == 0 {
			workers = 1
		}
		perWorkerGasLimit := cfg.gasLimit() / workers
		if perWorkerGasLimit == 0 {
			perWorkerGasLimit = cfg.gasLimit()
		}
		return repack.NewPolicyByName(packingPolicyCrossWorkerFillSender, repack.Constraints{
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

	// The feeder emits exactly TargetBlocks blocks.
	if got, want := len(setup.BenchmarkBlocks), cfg.TargetBlocks; got != want {
		t.Fatalf("benchmark blocks: got %d want TargetBlocks %d", got, want)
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
		TargetBlocks:  4,
		TTL:           2,
		Operation:     WriteOnly,
		NumWorkers:    1,
		GasLimit:      2_000_000,
	}
	setup, _ := newRepackE2ESetup(t, cfg, rand.New(rand.NewPCG(7, 8)))

	if got := countRepackE2ETransactions(setup.BenchmarkBlocks); got != setup.TxnsEmitted {
		t.Fatalf("benchmark tx count %d disagrees with TxnsEmitted %d", got, setup.TxnsEmitted)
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
	if replayed != setup.TxnsEmitted {
		t.Fatalf("expected %d replayed receipts, got %d", setup.TxnsEmitted, replayed)
	}
}

// TestRepackE2ESetupSenderNoncesAreContiguousPrefixes verifies the invariant the
// reset-on-drop generator guarantees: across the emitted chain, each sender's
// nonces form a contiguous prefix 0,1,2,… with no gaps. A gap would mean a dropped
// (or skipped) nonce stranded a later one, which would make re-execution fail.
func TestRepackE2ESetupSenderNoncesAreContiguousPrefixes(t *testing.T) {
	cfg := smallRepackE2EConfig()
	setup, _ := newRepackE2ESetup(t, cfg, rand.New(rand.NewPCG(3, 4)))
	signer := types.LatestSigner(setup.Gspec.Config)

	// Collect each sender's nonces in chain (emission) order.
	nonces := make(map[common.Address][]uint64)
	for _, block := range setup.BenchmarkBlocks {
		for _, tx := range block.Transactions() {
			sender, err := types.Sender(signer, tx)
			if err != nil {
				t.Fatalf("recover sender for %s: %v", tx.Hash(), err)
			}
			nonces[sender] = append(nonces[sender], tx.Nonce())
		}
	}
	if len(nonces) == 0 {
		t.Fatalf("no senders found in emitted blocks")
	}
	for sender, ns := range nonces {
		for i, n := range ns {
			if n != uint64(i) {
				t.Fatalf("sender %s nonces are not a contiguous prefix: %v (index %d = %d)", sender, ns, i, n)
			}
		}
	}
}

// TestRepackE2ESetupCrossWorkerEmitsSchedulePerBlock checks the §12 invariant that
// the cw_fillsender packing emits exactly one non-nil schedule per emitted block
// (the schedule the deterministic-prebuilt executor consumes), exercising the
// windowed feeder on the cross-worker path.
func TestRepackE2ESetupCrossWorkerEmitsSchedulePerBlock(t *testing.T) {
	cfg := smallRepackE2EConfig()
	cfg.PackingPolicy = packingPolicyCrossWorkerFillSender
	cfg.NumContracts = 8
	cfg.NumKeys = 64
	cfg.NumWorkers = 4
	setup, schedules := newRepackE2ESetup(t, cfg, rand.New(rand.NewPCG(5, 6)))

	if got := len(setup.BenchmarkBlocks); got != cfg.TargetBlocks {
		t.Fatalf("benchmark blocks: got %d want TargetBlocks %d", got, cfg.TargetBlocks)
	}
	if len(schedules) != cfg.TargetBlocks {
		t.Fatalf("schedules: got %d want %d", len(schedules), cfg.TargetBlocks)
	}
	for i, s := range schedules {
		if s == nil {
			t.Fatalf("block %d has a nil schedule", i)
		}
	}
}

// TestRepackE2ECalibration sweeps the BatchSize overload factor and TTL across a
// few representative conflict levels, printing the feeder's operating point (drop
// rate, gas utilization, txns/block, IBP, txns-fed/block). It calls only
// newRepackE2ESetup — the operating point is a property of packing, not the
// executor — so it stays tractable. Gated behind REPACK_CALIBRATE: it is a slow
// analysis sweep, not an assertion test.
//
//	REPACK_CALIBRATE=1 go test -run TestRepackE2ECalibration -v -timeout 30m ./tests/microbench/
func TestRepackE2ECalibration(t *testing.T) {
	if os.Getenv("REPACK_CALIBRATE") == "" {
		t.Skip("set REPACK_CALIBRATE=1 to run the BatchSize/TTL calibration sweep")
	}
	const (
		workers      = 4
		numContracts = 5000
		targetBlocks = 8
		keysPerTx    = 5
		ttl          = 3
	)
	gasLimit := repackPerWorkerGasLimit * uint64(workers)
	minGas := repackTxGasLimit(ReadWrite, keysPerTx, 1)
	maxTxnsPerBlock := int(gasLimit / minGas)

	// NumKeys (slots/contract) is the real conflict axis: with NumKeys=1 the
	// contract IS the conflict unit and Zipf serializes its hot stream (low IBP);
	// with NumKeys=1000 the slot space dilutes conflict and IBP stays high even at
	// high Zipf. Sweep NumKeys × Zipf × overload.
	numKeysVals := []int{1, 1000}
	zipfs := []float64{0.0, 2.0}          // uniform vs heavy contract skew
	overloads := []float64{1.0, 1.5, 2.5} // BatchSize as a multiple of one block

	t.Logf("cw_fillsender w%d, rhw rounds=1 keys=%d, NumContracts=%d, TargetBlocks=%d, TTL=%d; maxTxnsPerBlock=%d",
		workers, keysPerTx, numContracts, targetBlocks, ttl, maxTxnsPerBlock)
	t.Logf("%-7s %-5s %-5s %-6s | %-7s %-7s %-8s %-6s %-8s",
		"numkeys", "zipf", "ovld", "bs", "drop%", "util%", "txs/blk", "ibp", "fed/blk")
	for _, nk := range numKeysVals {
		for _, zs := range zipfs {
			for _, ov := range overloads {
				cfg := repackE2EConfig{
					PackingPolicy: packingPolicyCrossWorkerFillSender,
					NumContracts:  numContracts,
					ZipfS:         zs,
					NumKeys:       nk,
					KeysPerTx:     keysPerTx,
					HashRounds:    1,
					Operation:     ReadWrite,
					NumWorkers:    workers,
					GasLimit:      gasLimit,
					TargetBlocks:  targetBlocks,
					TTL:           ttl,
					BatchSize:     int(ov * float64(maxTxnsPerBlock)),
				}
				setup, _ := newRepackE2ESetup(t, cfg, rand.New(rand.NewPCG(42, 0)))
				var gas uint64
				for _, blk := range setup.BenchmarkBlocks {
					gas += blk.GasUsed()
				}
				n := float64(len(setup.BenchmarkBlocks))
				util := 100 * float64(gas) / (n * float64(gasLimit))
				drop := 0.0
				if setup.TxnsFed > 0 {
					drop = 100 * float64(setup.TxnsDropped) / float64(setup.TxnsFed)
				}
				t.Logf("%-7d %-5.1f %-5.1f %-6d | %-7.1f %-7.1f %-8.0f %-6.1f %-8.0f",
					nk, zs, ov, cfg.BatchSize, drop, util,
					float64(setup.TxnsEmitted)/n, setup.AverageIBP, float64(setup.TxnsFed)/n)
			}
		}
	}
}

func smallRepackE2EConfig() repackE2EConfig {
	return repackE2EConfig{
		PackingPolicy: packingPolicySequentialFill,
		NumContracts:  2,
		ZipfS:         0,
		NumKeys:       16,
		KeysPerTx:     2,
		TargetBlocks:  4,
		TTL:           2,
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
