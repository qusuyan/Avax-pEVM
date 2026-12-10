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
	"time"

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
// in runtime_state.go, findGap in cross_worker_tunable_helpers.go): slack in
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

// sampleKeysPerTx draws a per-transaction key-access count from a geometric
// distribution with the given mean (>=1): most transactions touch few slots and a
// few touch many. mean<=1 returns 1. The result is capped so a single tx at 1 hash
// round stays within ~90% of a worker-lane gas budget (rounds are capped further
// against the sampled key count in sampleHashRounds).
func sampleKeysPerTx(rng *rand.Rand, mean int, op OperationType) int {
	if mean <= 1 {
		return 1
	}
	p := 1.0 / float64(mean)
	k := 1 + int(math.Floor(math.Log(1.0-rng.Float64())/math.Log(1.0-p)))
	maxK := 1
	budget := uint64(repackPerWorkerGasLimit) * 9 / 10
	perKey := repackTxGasLimit(op, 2, 1) - repackTxGasLimit(op, 1, 1)
	base := repackTxGasLimit(op, 1, 1) - perKey // gas with zero keys
	if perKey > 0 && budget > base {
		maxK = int((budget - base) / perKey)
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
	// cross_worker: the cross-worker policy with the relaxed (per-sender nonce
	// order) fill probe, resolved via repack.NewPolicyByName. Emits a per-block
	// schedule consumed by the deterministic-prebuilt executor.
	packingPolicyCrossWorker = "cross_worker"
	// cross_worker_foldwaw: cross_worker but respect-WAW (commutative deltas
	// treated as ordinary conflicting writes). Same packing, schedule, and executor
	// set as cross_worker — used to A/B the deterministic executor on skip-WAW vs
	// respect-WAW blocks (reexec count + txn/s).
	packingPolicyCrossWorkerFoldWAW = "cross_worker_foldwaw"
	// very_bad: the deliberately-bad single-lane policy that prefers RAW-conflicting
	// content (long dependency chains, low IBP) while still filling blocks. Like
	// sequential_fill it is single-worker and emits no schedule, so its one queue
	// gets the whole block budget and it runs under the schedule-free executors.
	packingPolicyVeryBad = "very_bad"
	// cw_lazyopen75
	packingPolicyLazyOpen = "cw_lazyopen75"
)

// repackWorkerCounts is the worker sweep for the parallel executors
// (sequential-validation, block-stm, deterministic-prebuilt). It mirrors the
// worker counts used by BenchmarkParallelEVM in benchmark_test.go.
var repackWorkerCounts = []int{1, 2, 4, 6, 8, 10, 12, 14, 16}

// repackPerWorkerGasLimit is the per-worker (single-lane) gas budget, held fixed across
// the worker sweep and stored directly in repackE2EConfig.GasLimit. The genesis/block
// gas limit is this value times the worker count (blockGasLimit), so the per-worker lane
// budget stays constant as workers scale instead of shrinking out of a fixed block
// total. This makes the two packings emit blocks of identical total size at every worker
// count: cross_worker gives each of its w lanes exactly this budget, and sequential_fill
// gives its single queue w× this budget. Set to ~one realistic block of gas per lane, so
// block totals are 20M×workers (20M at w1 up to 160M at w8). Because the mempool base is
// derived from this per-worker budget (not the block total), the candidate-pool size is
// independent of the worker count and controlled purely by MempoolScale.
const repackPerWorkerGasLimit = 20_000_000

// repackExecSpec names a parallel executor (legend label + executor type) replayed
// over a packed block sequence.
type repackExecSpec struct{ name, typ string }

// repackParallelExecutors lists the executors replayed per packing: every
// executor on cross_worker (incl. the schedule-consuming deterministic-prebuilt) and
// all but deterministic-prebuilt on sequential_fill (which emits no schedule).
// deterministic-block-stm is schedule-free like block-stm, so it replays any
// packing; on the cross-worker packings (cross_worker_foldwaw, cw_lazyopen75)
// it lines up against the other schedule-deterministic executors
// (deterministic, deterministic-prebuilt). The "serial" entry is the native
// serial baseline (no executor type): it runs only on the single-lane (w1)
// packing, once per (zipf, packing).
//
// REPACK_WRAPPED=1 additionally replays every packing that hosts deterministic or
// deterministic-block-stm under its counterparts built on the generic
// deterministic scheduler wrapper (wrapped-deterministic and
// wrapped-deterministic-eager, wrapped-deterministic-block-stm), listed right
// after it. They are opt-in so the default matrix and its analysis scripts are
// unchanged.
func repackParallelExecutors() map[string][]repackExecSpec {
	executors := repackBaseParallelExecutors()
	if os.Getenv("REPACK_WRAPPED") != "1" {
		return executors
	}
	wrapped := map[string][]repackExecSpec{
		blockexecutor.ExecutorTypeDeterministic: {
			{"wrapped-deterministic", blockexecutor.ExecutorTypeWrappedDeterministic},
			{"wrapped-deterministic-eager", blockexecutor.ExecutorTypeWrappedDeterministicEager},
		},
		blockexecutor.ExecutorTypeDeterministicBlockSTM: {
			{"wrapped-deterministic-block-stm", blockexecutor.ExecutorTypeWrappedDeterministicBlockSTM},
		},
	}
	for packing, specs := range executors {
		var withWrapped []repackExecSpec
		for _, spec := range specs {
			withWrapped = append(withWrapped, spec)
			withWrapped = append(withWrapped, wrapped[spec.typ]...)
		}
		executors[packing] = withWrapped
	}
	return executors
}

func repackBaseParallelExecutors() map[string][]repackExecSpec {
	return map[string][]repackExecSpec{
		packingPolicySequentialFill: {
			{"serial", ""},
			{"sequential-validate", blockexecutor.ExecutorTypeSequentialValidate},
			{"block-stm", blockexecutor.ExecutorTypeBlockSTM},
			{"informed", blockexecutor.ExecutorTypeInformed},
		},
		// cross_worker currently hosts only the serial baseline: it is packed
		// (and its w1 baseline measured) by the mempool sweep, which runs no
		// parallel executors on it.
		packingPolicyCrossWorker: {
			{"serial", ""},
		},
		packingPolicyCrossWorkerFoldWAW: {
			{"deterministic", blockexecutor.ExecutorTypeDeterministic},
			{"deterministic-prebuilt", blockexecutor.ExecutorTypeDeterministicPrebuilt},
			{"deterministic-block-stm", blockexecutor.ExecutorTypeDeterministicBlockSTM},
			{"informed", blockexecutor.ExecutorTypeInformed},
		},
		packingPolicyLazyOpen: {
			{"deterministic", blockexecutor.ExecutorTypeDeterministic},
			{"deterministic-prebuilt", blockexecutor.ExecutorTypeDeterministicPrebuilt},
			{"deterministic-block-stm", blockexecutor.ExecutorTypeDeterministicBlockSTM},
			{"informed", blockexecutor.ExecutorTypeInformed},
		},
		packingPolicyVeryBad: {
			{"sequential-validate", blockexecutor.ExecutorTypeSequentialValidate},
			{"block-stm", blockexecutor.ExecutorTypeBlockSTM},
			{"informed", blockexecutor.ExecutorTypeInformed},
		},
	}
}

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
	// BatchSize: transactions offered per window (the offered-load knob), i.e. the
	//   mempool / candidate pool a block is packed from. When 0, it is derived as
	//   MempoolScale × one per-worker lane's capacity (so TTL bites and the pool
	//   overloads). This base is independent of the worker count.
	// MempoolScale: mempool size as a multiple of one per-worker lane's capacity
	//   (gasLimit/minGasPerTx, with gasLimit the per-worker budget — NOT scaled by
	//   workers). Only used when BatchSize == 0; 0 falls back to defaultMempoolScale.
	TargetBlocks int
	TTL          int
	BatchSize    int
	MempoolScale float64
	Operation    OperationType
	NumWorkers   int
	ExecutorType string
	TxnStateType string
	StateScheme  string
	// GasLimit is the PER-WORKER (single-lane) gas budget. The genesis/block gas limit
	// is this times the worker count (blockGasLimit): sequential_fill's single queue
	// gets the whole block (GasLimit × workers), and each cross_worker lane gets exactly
	// GasLimit. 0 defaults to defaultGasLimit. Keeping the per-worker budget here (rather
	// than the scaled block total) lets the mempool base stay worker-count-independent.
	GasLimit uint64
	// PackingPolicy selects the repack policy used to build the chain:
	// "sequential_fill" (single-worker baseline packing, no schedule) or
	// "cross_worker" (conflict-aware cross-worker packing that emits a
	// per-block schedule consumed by the deterministic-prebuilt executor).
	PackingPolicy string
}

// gasLimit is the per-worker (single-lane) gas budget; see the GasLimit field.
func (c repackE2EConfig) gasLimit() uint64 {
	if c.GasLimit == 0 {
		return defaultGasLimit
	}
	return c.GasLimit
}

// workerCount is NumWorkers clamped to >= 1 (serial / single-lane packing uses 1).
func (c repackE2EConfig) workerCount() uint64 {
	if c.NumWorkers <= 0 {
		return 1
	}
	return uint64(c.NumWorkers)
}

// blockGasLimit is the whole block's gas budget = per-worker budget × worker count.
func (c repackE2EConfig) blockGasLimit() uint64 {
	return c.gasLimit() * c.workerCount()
}

// defaultMempoolScale is the mempool / candidate-pool size as a multiple of one
// per-worker lane's capacity (per-worker gas budget / minGasPerTx — independent of the
// worker count) when neither BatchSize nor MempoolScale is set. A larger pool gives the
// packing policy more (mostly non-conflicting) candidates per block to choose from.
const defaultMempoolScale = 12

// mempoolScale returns the candidate-pool multiple used to derive BatchSize when it
// is not set explicitly. Precedence: cfg.MempoolScale, then the REPACK_OVERLOAD env
// override, then defaultMempoolScale.
func (c repackE2EConfig) mempoolScale() float64 {
	if c.MempoolScale > 0 {
		return c.MempoolScale
	}
	if f := os.Getenv("REPACK_OVERLOAD"); f != "" {
		if v, err := strconv.ParseFloat(f, 64); err == nil && v > 0 {
			return v
		}
	}
	return defaultMempoolScale
}

// BenchmarkRepackEndToEndMicrobench packs each block sequence once per
// (Zipf, packing, worker count) and re-executes the shared blocks under every
// applicable executor. Packing (deploy + speculative execution) dominates and is
// executor-independent, so it is not repeated per executor.
//
// Fixed workload (see repack_rounds_sweep_config.md): rhw (read-hash-write),
// NumContracts=10000, NumKeys=1 (the contract is the conflict unit, so Zipf sets
// the conflict rate), KeysPerTx mean 20 and HashRounds mean 50 — each drawn per-tx
// from a geometric distribution — DeltaTxnState, Firewood, TargetBlocks=20, TTL=3,
// default 8× mempool (defaultMempoolScale).
//
// Swept: Zipf; packing × executor (see repackParallelExecutors: seqfill hosts
// the schedule-free executors seq-validate/block-stm/deterministic-block-stm,
// cross_worker_foldwaw the schedule-deterministic set deterministic/
// deterministic-prebuilt/deterministic-block-stm); and worker count for the
// parallel executors (serial is single-threaded, one case/packing).
//
// Sub-benchmark naming: zipf_{z}/{packing}/{executor}[/w{w}].
func BenchmarkRepackEndToEndMicrobench(b *testing.B) {
	base := repackE2EConfig{
		NumContracts: 10_000,
		NumKeys:      1,
		KeysPerTx:    20, // mean of a per-tx geometric distribution of slot accesses
		HashRounds:   50, // mean of a per-tx geometric distribution of KECCAK rounds
		Operation:    ReadWrite,
		TargetBlocks: 5,
		TTL:          3,
		BatchSize:    0, // 0 => derive an 8× mempool (defaultMempoolScale) of one block
		TxnStateType: parallel.TxnStateTypeDelta,
		StateScheme:  customrawdb.FirewoodScheme,
	}
	// REPACK_TARGET_BLOCKS overrides the number of measured blocks per cell. Fewer
	// blocks shortens the packing feed (one window per block) at the cost of more
	// per-cell noise — handy for quick directional sweeps.
	if v := os.Getenv("REPACK_TARGET_BLOCKS"); v != "" {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n < 1 {
			b.Fatalf("REPACK_TARGET_BLOCKS: parse %q: %v", v, err)
		}
		base.TargetBlocks = n
	}
	// REPACK_KEYS_PER_TX / REPACK_HASH_ROUNDS / REPACK_OPERATION override the
	// workload shape (means of the per-tx geometric distributions and the contract
	// operation). Defaults are unchanged when unset. REPACK_OPERATION accepts
	// "readonly" (readSlots: one SLOAD per key) or "readwrite" (hashSlots:
	// SLOAD+KECCAK+SSTORE per key).
	if v := os.Getenv("REPACK_KEYS_PER_TX"); v != "" {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n < 1 {
			b.Fatalf("REPACK_KEYS_PER_TX: parse %q: %v", v, err)
		}
		base.KeysPerTx = n
	}
	if v := os.Getenv("REPACK_HASH_ROUNDS"); v != "" {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n < 1 {
			b.Fatalf("REPACK_HASH_ROUNDS: parse %q: %v", v, err)
		}
		base.HashRounds = n
	}
	if v := os.Getenv("REPACK_OPERATION"); v != "" {
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "readonly":
			base.Operation = ReadOnly
		case "readwrite":
			base.Operation = ReadWrite
		default:
			b.Fatalf("REPACK_OPERATION: unknown value %q (want readonly|readwrite)", v)
		}
	}
	zipfVals := []float64{0.0, 0.5, 0.75, 1.0, 1.25, 1.5, 1.75, 2.0}
	// REPACK_ZIPF (comma-separated floats) restricts the swept Zipf values. The
	// worker sweep (x = worker count) fixes Zipf at a single value, so setting e.g.
	// REPACK_ZIPF=1.5 runs only that slice instead of building the full Zipf matrix
	// (whose setups are constructed unconditionally, before the -bench filter).
	if v := os.Getenv("REPACK_ZIPF"); v != "" {
		zipfVals = zipfVals[:0]
		for _, f := range strings.Split(v, ",") {
			z, err := strconv.ParseFloat(strings.TrimSpace(f), 64)
			if err != nil {
				b.Fatalf("REPACK_ZIPF: parse %q: %v", f, err)
			}
			zipfVals = append(zipfVals, z)
		}
	}

	parallelExecutors := repackParallelExecutors()

	// REPACK_PACKINGS (comma-separated policy names) restricts which packings are
	// built and run, e.g. REPACK_PACKINGS=cross_worker. Setups are constructed
	// unconditionally per packing (before the -bench filter), so this avoids paying
	// the packing cost of policies a focused run does not need.
	packings := []string{packingPolicySequentialFill, packingPolicyLazyOpen, packingPolicyCrossWorkerFoldWAW}
	if v := os.Getenv("REPACK_PACKINGS"); v != "" {
		want := make(map[string]bool)
		for _, p := range strings.Split(v, ",") {
			want[strings.TrimSpace(p)] = true
		}
		var filtered []string
		for _, p := range packings {
			if want[p] {
				filtered = append(filtered, p)
			}
		}
		if len(filtered) == 0 {
			b.Fatalf("REPACK_PACKINGS=%q matched none of %v", v, packings)
		}
		packings = filtered
	}

	// REPACK_WORKERS (comma-separated ints) restricts the swept worker counts.
	// The zipfian sweep (x = Zipf) fixes the worker count, so setting e.g.
	// REPACK_WORKERS=8 builds only the w8 setups per (zipf, packing) instead of the
	// whole worker matrix (constructed unconditionally, before the -bench filter).
	workerCounts := repackWorkerCounts
	if v := os.Getenv("REPACK_WORKERS"); v != "" {
		workerCounts = nil
		for _, s := range strings.Split(v, ",") {
			n, err := strconv.Atoi(strings.TrimSpace(s))
			if err != nil || n < 1 {
				b.Fatalf("REPACK_WORKERS: parse %q: %v", s, err)
			}
			workerCounts = append(workerCounts, n)
		}
	}

	seed := uint64(time.Now().UnixNano())
	if v := os.Getenv("REPACK_SEED"); v != "" {
		s, err := strconv.ParseUint(strings.TrimSpace(v), 10, 64)
		if err != nil {
			b.Fatalf("REPACK_SEED: parse %q: %v", v, err)
		}
		seed = s
	}
	b.Logf("Using random seed %d\n", seed)

	for _, zs := range zipfVals {
		for _, packing := range packings {
			tag := packingTag(packing)

			// Executors swept over worker counts; pack once per (packing, w),
			// then replay the same blocks under each executor. GasLimit holds the
			// fixed per-worker budget; the block total is per-worker × w
			// (blockGasLimit). The "serial" entry replays the single-lane (w1)
			// packing under the native executor, so it runs only in the w1
			// iteration — one case per (zipf, packing).
			for _, w := range workerCounts {
				if w != 8 && w != 16 && zs != 0 && zs != 1 && zs != 1.5 {
					continue
				}
				packCfg := base
				packCfg.ZipfS, packCfg.PackingPolicy, packCfg.NumWorkers, packCfg.GasLimit = zs, packing, w, repackPerWorkerGasLimit
				setup, schedules := newRepackE2ESetup(b, packCfg, rand.New(rand.NewPCG(seed, 0)))
				gas := packCfg.blockGasLimit()
				for _, ex := range parallelExecutors[packing] {
					setup, schedules, ex, w, gas := setup, schedules, ex, w, gas
					if ex.name == "serial" {
						if w != 1 {
							continue
						}
						b.Run(fmt.Sprintf("zipf_%.2f/%s/%s", zs, tag, ex.name), func(b *testing.B) {
							runRepackExecution(b, setup, nil, "", 0, gas)
						})
						continue
					}
					b.Run(fmt.Sprintf("zipf_%.2f/%s/%s/w%d", zs, tag, ex.name, w), func(b *testing.B) {
						runRepackExecution(b, setup, schedules, ex.typ, w, gas)
					})
				}
			}
		}
	}
}

// repackMempoolScales is the mempool-size sweep: the candidate-pool (mempool) size as a
// multiple of one per-worker lane's capacity (per-worker gas budget / minGasPerTx). A
// larger pool gives the packing policy more (mostly non-conflicting) candidates per
// block. The sweep brackets the fixed worker count (8): scale < 8 underfills the block,
// scale = 8 ~fills it, scale > 8 overloads it.
var repackMempoolScales = []float64{4, 8, 12, 16}

// repackMempoolSweepZipf / repackMempoolSweepWorkers fix the conflict rate and worker
// count for the mempool sweep, isolating mempool size as the only swept axis.
const (
	repackMempoolSweepZipf    = 1.5
	repackMempoolSweepWorkers = 8
)

// BenchmarkRepackMempoolSweepMicrobench sweeps the mempool scaling factor at a fixed
// Zipf 1.5 and 8 workers, packing each block sequence once per (mempool scale, packing)
// and re-executing the shared blocks under every applicable executor — a mempool-axis
// analogue of BenchmarkRepackEndToEndMicrobench. The fixed workload (NumContracts,
// NumKeys, KeysPerTx, HashRounds, TargetBlocks, TTL, DeltaTxnState, Firewood) matches
// the main benchmark; only the swept axis differs.
//
// Sub-benchmark naming: mempool_{scale}/{packing}/{executor}[/w{w}].
func BenchmarkRepackMempoolSweepMicrobench(b *testing.B) {
	base := repackE2EConfig{
		NumContracts: 10_000,
		NumKeys:      1,
		KeysPerTx:    20, // mean of a per-tx geometric distribution of slot accesses
		HashRounds:   50, // mean of a per-tx geometric distribution of KECCAK rounds
		Operation:    ReadWrite,
		TargetBlocks: 20,
		TTL:          3,
		BatchSize:    0, // 0 => derive the mempool from MempoolScale × one block
		TxnStateType: parallel.TxnStateTypeDelta,
		StateScheme:  customrawdb.FirewoodScheme,
		ZipfS:        repackMempoolSweepZipf,
	}

	parallelExecutors := repackParallelExecutors()

	seed := uint64(time.Now().UnixNano())
	if v := os.Getenv("REPACK_SEED"); v != "" {
		s, err := strconv.ParseUint(strings.TrimSpace(v), 10, 64)
		if err != nil {
			b.Fatalf("REPACK_SEED: parse %q: %v", v, err)
		}
		seed = s
	}
	b.Logf("Using random seed %d\n", seed)

	for _, scale := range repackMempoolScales {
		for _, packing := range []string{packingPolicySequentialFill, packingPolicyCrossWorker} {
			tag := packingTag(packing)
			scaleTag := fmt.Sprintf("%g", scale)

			// Executors at the fixed sweep worker count; pack once per (packing,
			// scale), then replay the same blocks under each executor. GasLimit
			// holds the fixed per-worker budget; the block total is per-worker × w
			// (blockGasLimit). The "serial" entry replays its own single-lane
			// (w1) packing under the native executor — one case per
			// (scale, packing).
			w := repackMempoolSweepWorkers
			packCfg := base
			packCfg.PackingPolicy, packCfg.NumWorkers, packCfg.GasLimit, packCfg.MempoolScale =
				packing, w, repackPerWorkerGasLimit, scale
			setup, schedules := newRepackE2ESetup(b, packCfg, rand.New(rand.NewPCG(42, 0)))
			gas := packCfg.blockGasLimit()
			for _, ex := range parallelExecutors[packing] {
				setup, schedules, ex, gas := setup, schedules, ex, gas
				if ex.name == "serial" {
					serCfg := base
					serCfg.PackingPolicy, serCfg.NumWorkers, serCfg.GasLimit, serCfg.MempoolScale =
						packing, 1, repackPerWorkerGasLimit, scale
					serSetup, _ := newRepackE2ESetup(b, serCfg, rand.New(rand.NewPCG(seed, 0)))
					serGas := serCfg.blockGasLimit()
					b.Run(fmt.Sprintf("mempool_%s/%s/%s", scaleTag, tag, ex.name), func(b *testing.B) {
						runRepackExecution(b, serSetup, nil, "", 0, serGas)
					})
					continue
				}
				b.Run(fmt.Sprintf("mempool_%s/%s/%s/w%d", scaleTag, tag, ex.name, w), func(b *testing.B) {
					runRepackExecution(b, setup, schedules, ex.typ, w, gas)
				})
			}
		}
	}
}

// blockTimingLogEnv is the env var coreth reads (graft/coreth/core/blockchain.go)
// to write its per-block timing + resource log. Setting it makes coreth sample
// CPU utilization and cache-disk I/O (via gopsutil, at device granularity) for each
// inserted block; we point it at a per-cell file and read those numbers back rather
// than measuring resources ourselves.
const blockTimingLogEnv = "CORETH_PER_BLOCK_TIMING_LOG_FILE"

// resourceMeans is the mean of coreth's per-block hardware samples over a set of
// blocks. n==0 means no matching rows were found (file/columns absent), so the
// caller skips the hardware metrics.
type resourceMeans struct {
	n                                      int
	cpuUtilPct                             float64
	readMBs, writeMBs, readIOPS, writeIOPS float64
}

// readBlockTimingLog parses coreth's per-block timing CSV at path and averages its
// resource columns (cpu_utilization_percent, cache_disk_*_bytes_per_second,
// cache_disk_*_iops) over the rows whose block_number is in want. A missing file or
// missing columns yields n==0.
func readBlockTimingLog(path string, want map[uint64]bool) resourceMeans {
	data, err := os.ReadFile(path)
	if err != nil {
		return resourceMeans{}
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) < 2 {
		return resourceMeans{}
	}
	idx := map[string]int{}
	for i, name := range strings.Split(lines[0], ",") {
		idx[name] = i
	}
	col := func(fields []string, name string) float64 {
		i, ok := idx[name]
		if !ok || i >= len(fields) {
			return 0
		}
		v, _ := strconv.ParseFloat(fields[i], 64)
		return v
	}
	var m resourceMeans
	for _, line := range lines[1:] {
		fields := strings.Split(line, ",")
		if want != nil && !want[uint64(col(fields, "block_number"))] {
			continue
		}
		m.cpuUtilPct += col(fields, "cpu_utilization_percent")
		m.readMBs += col(fields, "cache_disk_read_bytes_per_second") / 1e6
		m.writeMBs += col(fields, "cache_disk_write_bytes_per_second") / 1e6
		m.readIOPS += col(fields, "cache_disk_read_iops")
		m.writeIOPS += col(fields, "cache_disk_write_iops")
		m.n++
	}
	if m.n > 0 {
		f := float64(m.n)
		m.cpuUtilPct /= f
		m.readMBs /= f
		m.writeMBs /= f
		m.readIOPS /= f
		m.writeIOPS /= f
	}
	return m
}

// runRepackExecution re-executes setup.BenchmarkBlocks under one executor and
// reports the full coreth statistics. Packing (the expensive, executor-independent
// step) is done once by the caller and passed in via setup/schedules, so the same
// blocks are measured under several executors without re-packing. execType "" (with
// numWorkers 0) selects the native serial executor; gasLimit is the per-block gas
// budget the blocks were packed against (for the gas-utilization metric).
func runRepackExecution(b *testing.B, setup *Setup, schedules []*blockexecutor.Schedule, execType string, numWorkers int, gasLimit uint64) {
	b.Helper()
	// Per-iteration heap allocations: a hardware-resource proxy reported alongside
	// the timing metrics (ns/op + allocs/op + B/op).
	b.ReportAllocs()

	vmCfg := buildRepackVMConfig(repackE2EConfig{
		ExecutorType: execType,
		NumWorkers:   numWorkers,
		TxnStateType: parallel.TxnStateTypeDelta,
	})
	prebuilt := execType == blockexecutor.ExecutorTypeDeterministicPrebuilt
	informed := execType == blockexecutor.ExecutorTypeInformed

	if prebuilt {
		// The prebuilt executor consumes the schedule installed via the
		// package-level SetCurrentSchedule before each block insert. Save and
		// restore any schedule another test in this binary may have installed.
		prev := blockexecutor.SetCurrentSchedule(nil)
		defer blockexecutor.SetCurrentSchedule(prev)
	}
	if informed {
		// Likewise the informed executor consumes the dependency DAG installed
		// via SetCurrentDependencyDAG before each block insert.
		prev := blockexecutor.SetCurrentDependencyDAG(nil)
		defer blockexecutor.SetCurrentDependencyDAG(prev)
		if len(setup.DependencyDAGs) != len(setup.BenchmarkBlocks) {
			b.Fatalf("informed executor needs one dependency DAG per benchmark block, have %d for %d blocks", len(setup.DependencyDAGs), len(setup.BenchmarkBlocks))
		}
	}

	b.StopTimer()
	b.ResetTimer()

	totalBenchmarkTxs := countRepackE2ETransactions(setup.BenchmarkBlocks)

	// Block utilization of the repacked blocks: how full each emitted block is
	// relative to the whole-block gas budget (gasLimit, = per-worker budget × workers),
	// plus the average transaction count per block. These are properties of the packing
	// (constant across iterations); low gas utilization means the policy could not
	// fill blocks — e.g. conflicts forcing transactions onto separate blocks.
	numBenchmarkBlocks := len(setup.BenchmarkBlocks)
	var totalBenchmarkGas uint64
	benchBlockNums := make(map[uint64]bool, len(setup.BenchmarkBlocks))
	for _, blk := range setup.BenchmarkBlocks {
		totalBenchmarkGas += blk.GasUsed()
		benchBlockNums[blk.NumberU64()] = true
	}

	// Enable coreth's per-block timing/resource log for the duration of this run,
	// restoring whatever was set before so other tests in the binary are unaffected.
	prevEnv, hadEnv := os.LookupEnv(blockTimingLogEnv)
	defer func() {
		if hadEnv {
			os.Setenv(blockTimingLogEnv, prevEnv)
		} else {
			os.Unsetenv(blockTimingLogEnv)
		}
	}()

	for i := 0; i < b.N; i++ {
		chainDataDir := setup.ChainDataDir(i)
		// Fresh per-(executor,iteration) log file; coreth truncates it on open and
		// flushes on chain.Stop(). execType "" is the native serial executor.
		execTag := execType
		if execTag == "" {
			execTag = "serial"
		}
		timingLog := filepath.Join(setup.TempBase, fmt.Sprintf("blocktiming-%s-%d.csv", execTag, i))
		os.Setenv(blockTimingLogEnv, timingLog)
		chain, err := core.NewBlockChain(
			rawdb.NewMemoryDatabase(), setup.NewCacheConfig(i), setup.Gspec,
			dummy.NewCoinbaseFaker(), vmCfg, common.Hash{}, false,
		)
		if err != nil {
			b.Fatalf("NewBlockChain iter %d: %v", i, err)
		}
		if err := insertRepackBlocks(chain, setup.DeployBlocks, nil, nil, prebuilt, informed); err != nil {
			chain.Stop()
			b.Fatalf("InsertChain deploy iter %d: %v", i, err)
		}

		core.ClearStats()
		b.StartTimer()
		if err := insertRepackBlocks(chain, setup.BenchmarkBlocks, schedules, setup.DependencyDAGs, prebuilt, informed); err != nil {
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

		execTime, validationTime, commitTime, reexec, firstExecutionTime, reexecutionTime, reexecutionFirstExecTime, firstExecutionFinishTime, parallelReaderTime, readSetValidationTime, writeSetCommitTime, firstExecutionGasRatio, readSetValidationGasRatio, reexecutionGasRatio, writeSetCommitGasRatio, reexecdTxnCount, reexecdLastReexecTime, workerRunTime, workerSpinWaitTime := core.ReportStats()
		b.ReportMetric(float64(reexecdTxnCount), "reexecdTxns")
		b.ReportMetric(float64(workerRunTime)/1e6, "workerRunTimeMs")
		b.ReportMetric(float64(workerSpinWaitTime)/1e6, "workerSpinWaitTimeMs")
		b.ReportMetric(float64(execTime)/1e6, "execTimeMs")
		b.ReportMetric(float64(validationTime)/1e6, "validationTimeMs")
		b.ReportMetric(float64(commitTime)/1e6, "commitTimeMs")
		// Aggregate re-execution time (summed across workers) and the time at which
		// every txn had finished its first speculative execution.
		b.ReportMetric(float64(reexecutionTime)/1e6, "reexecutionTimeMs")
		b.ReportMetric(float64(firstExecutionFinishTime)/1e6, "firstExecFinishMs")
		b.ReportMetric(float64(reexec), "reexec")
		if numBenchmarkBlocks > 0 {
			b.ReportMetric(float64(numBenchmarkBlocks), "blocks")
			b.ReportMetric(float64(totalBenchmarkTxs)/float64(numBenchmarkBlocks), "txsPerBlock")
			b.ReportMetric(100*float64(totalBenchmarkGas)/(float64(numBenchmarkBlocks)*float64(gasLimit)), "blockGasUtilPct")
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
			// Gas- and time-weighted IBP: the same RAW chain weighted by consumed
			// gas / per-tx execution time (longest chain maximizes summed weight, so
			// it differs from the unweighted one). Reveals whether the parallel work
			// is the cheap work. Also a packing property, constant across iterations.
			b.ReportMetric(setup.AverageIBPGas, "ibpGasAvg")
			b.ReportMetric(setup.AggregateIBPGas, "ibpGasAgg")
			b.ReportMetric(setup.AverageIBPTime, "ibpTimeAvg")
			b.ReportMetric(setup.AggregateIBPTime, "ibpTimeAgg")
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
		// chain.Stop() flushes/closes coreth's per-block timing log. Average its
		// gopsutil-sampled CPU and cache-disk numbers over the benchmark blocks (the
		// deploy blocks share the file but are filtered out by block number). These
		// are coreth's own resource numbers (blockchain.go), not measured here.
		if res := readBlockTimingLog(timingLog, benchBlockNums); res.n > 0 {
			b.ReportMetric(res.cpuUtilPct, "cpuUtilPct")
			b.ReportMetric(res.readMBs, "diskReadMBs")
			b.ReportMetric(res.writeMBs, "diskWriteMBs")
			b.ReportMetric(res.readIOPS, "diskReadIOPS")
			b.ReportMetric(res.writeIOPS, "diskWriteIOPS")
		}
		os.Remove(timingLog)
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
// schedules slice) get a trivial single-worker sequential schedule. The
// informed executor likewise gets each block's dependency DAG installed
// first; blocks without one (deploy blocks, nil dags) get the chain DAG, in
// which every transaction depends on its predecessor, which is correct for
// any block. All other executors insert the blocks in a single bulk
// InsertChain call.
func insertRepackBlocks(chain *core.BlockChain, blocks []*types.Block, schedules []*blockexecutor.Schedule, dags []*blockexecutor.DependencyDAG, prebuilt, informed bool) error {
	if !prebuilt && !informed {
		_, err := chain.InsertChain(blocks)
		return err
	}
	for i, block := range blocks {
		if prebuilt {
			if schedules != nil {
				blockexecutor.SetCurrentSchedule(schedules[i])
			} else {
				blockexecutor.SetCurrentSchedule(sequentialScheduleForBlock(block))
			}
		}
		if informed {
			if dags != nil && dags[i] != nil {
				blockexecutor.SetCurrentDependencyDAG(dags[i])
			} else {
				blockexecutor.SetCurrentDependencyDAG(chainDependencyDAGForBlock(block))
			}
		}
		if _, err := chain.InsertChain([]*types.Block{block}); err != nil {
			return fmt.Errorf("insert block %d (height %d): %w", i, block.NumberU64(), err)
		}
	}
	return nil
}

// chainDependencyDAGForBlock is the dependency DAG in which every transaction
// depends on the one before it: it orders the block exactly like sequential
// execution, so it is correct for any block (and gives no parallelism).
func chainDependencyDAGForBlock(block *types.Block) *blockexecutor.DependencyDAG {
	n := block.Transactions().Len()
	preds := make([][]uint32, n)
	for i := 1; i < n; i++ {
		preds[i] = []uint32{uint32(i - 1)}
	}
	return &blockexecutor.DependencyDAG{Preds: preds}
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
	case blockexecutor.ExecutorTypeDeterministic:
		factory = blockexecutor.Factory(blockexecutor.NewDeterministicExecutorFactory)
	case blockexecutor.ExecutorTypeDeterministicPrebuilt:
		factory = blockexecutor.Factory(blockexecutor.NewDeterministicPrebuiltExecutorFactory)
	case blockexecutor.ExecutorTypeDeterministicBlockSTM:
		factory = blockexecutor.Factory(blockexecutor.NewDeterministicBlockSTMExecutorFactory)
	case blockexecutor.ExecutorTypeWrappedDeterministic:
		factory = blockexecutor.Factory(blockexecutor.NewWrappedDeterministicExecutorFactory)
	case blockexecutor.ExecutorTypeWrappedDeterministicEager:
		factory = blockexecutor.Factory(blockexecutor.NewWrappedDeterministicEagerExecutorFactory)
	case blockexecutor.ExecutorTypeWrappedDeterministicBlockSTM:
		factory = blockexecutor.Factory(blockexecutor.NewWrappedDeterministicBlockSTMExecutorFactory)
	case blockexecutor.ExecutorTypeInformed:
		factory = blockexecutor.Factory(blockexecutor.NewInformedExecutorFactory)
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

	// Per-worker (single-lane) transaction capacity = per-worker gas budget / minGas,
	// where minGas is the gas of the SMALLEST possible transaction: no state access at
	// all (0 keys), i.e. intrinsic + calldata/dispatch framing only (operation- and
	// round-independent). Using the true floor — not a mean-key tx — makes perWorkerTxns
	// an upper bound on txns per lane, so MempoolScale × this genuinely overloads the
	// block: real txns are far heavier (mean 20 keys, 50 rounds), so the candidate pool
	// holds many more txns than a block can fit, giving the policy room to be selective.
	// Keeping it per-worker makes the pool depend only on MempoolScale, not worker count.
	minGasPerTx := repackTxGasLimit(cfg.Operation, 0, 1)
	if minGasPerTx == 0 {
		minGasPerTx = 1
	}
	perWorkerTxns := int(cfg.gasLimit() / minGasPerTx)
	if perWorkerTxns < 1 {
		perWorkerTxns = 1
	}
	// One whole block's capacity (all lanes) = per-worker capacity × workers. Used to
	// size the sender pool so same-sender nonce chains stay rare at any worker count.
	maxTxnsPerBlock := perWorkerTxns * int(cfg.workerCount())

	// BatchSize is the offered-load knob (txns per window): the mempool / candidate
	// pool a block is packed from. Feeding more than one block holds leaves a
	// remainder that ages out via TTL. When unset it is derived as MempoolScale ×
	// one per-worker lane's capacity (default defaultMempoolScale) — worker-count
	// independent, so MempoolScale alone controls the pool. Calibration sweeps showed
	// block fullness is governed by the workload's conflict structure (set by
	// NumKeys), not by overload: genuinely serial cells (NumKeys=1, high Zipf,
	// IBP~1.7) stay gas-underfull regardless (a serial chain pins one lane while the
	// others idle), while low-conflict cells fill readily. A larger pool mainly gives
	// the packing policy more non-conflicting candidates to choose from.
	// MempoolScale (or the REPACK_OVERLOAD env override) sets the factor.
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = int(cfg.mempoolScale() * float64(perWorkerTxns))
		if batchSize < 1 {
			batchSize = 1
		}
	}

	// Sender pool: a bounded set reused round-robin (with per-sender nonces). Size it
	// at 10× the LARGER of one block's capacity and the per-window feed (batchSize), so
	// same-sender chains stay rare (usually length 1) regardless of worker count or
	// mempool scale. Sizing off batchSize matters because batchSize is worker-count
	// independent while block capacity scales with workers: at low worker counts (and at
	// high MempoolScale) the feed can exceed block capacity, and a pool sized only off
	// block capacity would let one TTL window (TTL × batchSize txns in flight) reuse the
	// same sender repeatedly, forging nonce-ordered sequential chains that deflate IBP.
	// With the 10× headroom, per-sender reuse over a TTL window is ≤ TTL/10, so chains
	// stay length 1. Each tx's conflict footprint (read/write sets) depends only on the
	// contract+slots, not the sender, so reuse does not change the conflict rate; it only
	// introduces per-sender nonce ordering.
	const senderPoolScale = 10
	poolBasis := maxTxnsPerBlock
	if batchSize > poolBasis {
		poolBasis = batchSize
	}
	senderPoolSize := senderPoolScale * poolBasis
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
		GasLimit: cfg.blockGasLimit(),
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
	// Every emitted block also gets its dependency DAG (Setup.DependencyDAGs),
	// the informed executor's input; the same setup serves every executor.
	txnBatchBuilder.SetEmitDependencyDAG(true)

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
		// Per-tx key-access count and KECCAK rounds are each drawn from a geometric
		// distribution (means cfg.KeysPerTx and cfg.HashRounds): most txns are light
		// and a few run long, giving realistic per-tx work variance. rounds is capped
		// against the sampled key count so a single tx stays within a worker-lane gas
		// budget.
		kpt := sampleKeysPerTx(rng, cfg.KeysPerTx, cfg.Operation)
		keyIDs := sampleKeys(rng, cfg.NumKeys, kpt)
		rounds := cfg.HashRounds
		if cfg.Operation == ReadWrite {
			rounds = sampleHashRounds(rng, cfg.HashRounds, kpt, cfg.Operation)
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
				repackTxGasLimit(cfg.Operation, kpt, rounds), gasPrice, calldata,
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
		dags            []*blockexecutor.DependencyDAG
		// Per-emitted-block IBP inputs, kept so the reported aggregates can be
		// computed after the overshoot trim. The *Gas/*Time slices carry the
		// weighted critical paths and block weight totals for the weighted IBPs.
		blockTxCounts  []int
		blockChains    []int
		blockGasChains []uint64
		blockTimeChain []int64
		blockTotalGas  []uint64
		blockTotalTime []int64
	)
	requireSchedule := cfg.ExecutorType == blockexecutor.ExecutorTypeDeterministicPrebuilt
	collect := func(emitted []*repack.EmittedBlock) {
		for _, eb := range emitted {
			if requireSchedule && eb.Schedule == nil {
				tb.Fatalf("policy %q emitted block %d without a schedule", cfg.PackingPolicy, eb.Block.NumberU64())
			}
			txCount, chain := 0, 0
			var gasChain, totalGas uint64
			var timeChain, totalTime int64
			if eb.Packed != nil {
				txCount = len(eb.Packed.Txs)
				chain = eb.Packed.LongestChain
				gasChain = eb.Packed.LongestGasChain
				timeChain = eb.Packed.LongestTimeChain
				// Block weight totals (numerators): summing is order-independent, so
				// it is done here over the placed txs rather than in the policy.
				for _, t := range eb.Packed.Txs {
					totalGas += t.Candidate.Metadata.EffectiveGas(t.Candidate.Tx.Gas())
					totalTime += t.Candidate.Metadata.ExecNanos
				}
			}
			ibp := 0.0
			if chain > 0 {
				ibp = float64(txCount) / float64(chain)
			}
			ibpGas := 0.0
			if gasChain > 0 {
				ibpGas = float64(totalGas) / float64(gasChain)
			}
			ibpTime := 0.0
			if timeChain > 0 {
				ibpTime = float64(totalTime) / float64(timeChain)
			}
			// Utilization: the block's used gas (its txns' total) over the gas it
			// can hold (per-worker limit times worker count) — matches summary.go.
			utilization := 0.0
			if eb.Packed != nil {
				if capacity := eb.Packed.GasLimit * uint64(cfg.NumWorkers); capacity > 0 {
					utilization = float64(totalGas) / float64(capacity)
				}
			}
			// Stream every emitted block's IBP to CSV (the measured set, plus a
			// possible one-block overshoot that the trim below discards).
			if ibpCSV != nil {
				rec := repack.IBPRecord{
					Index: len(benchmarkBlocks), Height: eb.Block.NumberU64(), TxCount: txCount, LongestChain: chain, IBP: ibp,
					TotalGas: totalGas, LongestGasChain: gasChain, IBPGas: ibpGas,
					TotalTimeNanos: totalTime, LongestTimeChain: timeChain, IBPTime: ibpTime,
					Utilization: utilization,
					// No filler source in the microbench, so stream and total coincide.
					StreamUtilization: utilization,
				}
				if err := ibpCSV.Write(rec); err != nil {
					tb.Fatalf("write ibp csv row: %v", err)
				}
			}
			if eb.DependencyDAG == nil {
				tb.Fatalf("policy %q emitted block %d without a dependency DAG", cfg.PackingPolicy, eb.Block.NumberU64())
			}
			benchmarkBlocks = append(benchmarkBlocks, eb.Block)
			schedules = append(schedules, eb.Schedule)
			dags = append(dags, eb.DependencyDAG)
			blockTxCounts = append(blockTxCounts, txCount)
			blockChains = append(blockChains, chain)
			blockGasChains = append(blockGasChains, gasChain)
			blockTimeChain = append(blockTimeChain, timeChain)
			blockTotalGas = append(blockTotalGas, totalGas)
			blockTotalTime = append(blockTotalTime, totalTime)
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
			emitted, procErr := txnBatchBuilder.ProcessTx(tx, uint64(window), j)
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
		dags = dags[:target]
		blockTxCounts = blockTxCounts[:target]
		blockChains = blockChains[:target]
		blockGasChains = blockGasChains[:target]
		blockTimeChain = blockTimeChain[:target]
		blockTotalGas = blockTotalGas[:target]
		blockTotalTime = blockTotalTime[:target]
	}

	var (
		ibpSum                 float64
		ibpTotalTx, ibpChainSm int
		ibpMaxChain            int
		// Weighted IBP accumulators: per-block-mean sums and aggregate numerators/
		// denominators (block weight totals over block critical-path weights).
		ibpGasSum, ibpTimeSum    float64
		gasTotalAll, gasChainAll uint64
		timeTotalAll, timeChnAll int64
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
		if blockGasChains[i] > 0 {
			ibpGasSum += float64(blockTotalGas[i]) / float64(blockGasChains[i])
		}
		if blockTimeChain[i] > 0 {
			ibpTimeSum += float64(blockTotalTime[i]) / float64(blockTimeChain[i])
		}
		gasTotalAll += blockTotalGas[i]
		gasChainAll += blockGasChains[i]
		timeTotalAll += blockTotalTime[i]
		timeChnAll += blockTimeChain[i]
	}
	nBlocks := float64(len(benchmarkBlocks))
	averageIBP := 0.0
	if len(benchmarkBlocks) > 0 {
		averageIBP = ibpSum / nBlocks
	}
	aggregateIBP := 0.0
	if ibpChainSm > 0 {
		aggregateIBP = float64(ibpTotalTx) / float64(ibpChainSm)
	}
	averageIBPGas, averageIBPTime := 0.0, 0.0
	if len(benchmarkBlocks) > 0 {
		averageIBPGas = ibpGasSum / nBlocks
		averageIBPTime = ibpTimeSum / nBlocks
	}
	aggregateIBPGas, aggregateIBPTime := 0.0, 0.0
	if gasChainAll > 0 {
		aggregateIBPGas = float64(gasTotalAll) / float64(gasChainAll)
	}
	if timeChnAll > 0 {
		aggregateIBPTime = float64(timeTotalAll) / float64(timeChnAll)
	}

	return &Setup{
		Gspec:            gspec,
		StateScheme:      cfg.StateScheme,
		TempBase:         tb.TempDir(),
		DeployBlocks:     deployBlocks,
		BenchmarkBlocks:  benchmarkBlocks,
		AverageIBP:       averageIBP,
		AggregateIBP:     aggregateIBP,
		MaxLongestChain:  ibpMaxChain,
		AverageIBPGas:    averageIBPGas,
		AggregateIBPGas:  aggregateIBPGas,
		AverageIBPTime:   averageIBPTime,
		AggregateIBPTime: aggregateIBPTime,
		TxnsFed:          txnsFed,
		TxnsEmitted:      countRepackE2ETransactions(benchmarkBlocks),
		TxnsDropped:      txnsDropped,
		DependencyDAGs:   dags,
		LongestChains:    blockChains,
	}, schedules
}

// packingTag is the short name used for a packing policy in sub-benchmark names.
func packingTag(policy string) string {
	switch policy {
	case packingPolicySequentialFill:
		return "seqfill"
	case packingPolicyCrossWorker:
		return "cw"
	case packingPolicyCrossWorkerFoldWAW:
		return "cwfoldwaw"
	case packingPolicyVeryBad:
		return "verybad"
	case packingPolicyLazyOpen:
		return "cwlazyopen"
	default:
		return policy
	}
}

func newRepackE2EPolicy(cfg repackE2EConfig) (repack.Policy, error) {
	switch cfg.PackingPolicy {
	case packingPolicySequentialFill:
		// Sequential fill is single-worker: its one queue gets the whole block budget
		// (per-worker budget × workers).
		return repack.NewSequentialFillPolicy(repack.Constraints{
			GasLimit:         cfg.blockGasLimit(),
			LookaheadBatches: 1,
		})
	case packingPolicyCrossWorker, packingPolicyCrossWorkerFoldWAW, packingPolicyLazyOpen:
		// Cross-worker gives each of its workers lanes exactly the per-worker budget;
		// the block total is therefore per-worker × workers (= blockGasLimit). The
		// _foldwaw variant is identical except it gates commutative deltas as writes.
		return repack.NewPolicyByName(cfg.PackingPolicy, repack.Constraints{
			Workers:          cfg.workerCount(),
			GasLimit:         cfg.gasLimit(),
			LookaheadBatches: 1,
		})
	case packingPolicyVeryBad:
		// very_bad is single-worker like sequential_fill: its one queue gets the whole
		// block budget (per-worker budget × workers).
		return repack.NewPolicyByName(packingPolicyVeryBad, repack.Constraints{
			GasLimit:         cfg.blockGasLimit(),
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

// TestVeryBadPolicyChainReplaysSerially builds a chain of repacked blocks with the
// single-worker very_bad policy (which deliberately prefers RAW-conflicting
// content and emits no schedule) and re-inserts the emitted blocks into a fresh
// chain under the default serial executor. A failure here means the microbench
// wiring of very_bad produced a block sequence that does not replay.
func TestVeryBadPolicyChainReplaysSerially(t *testing.T) {
	cfg := repackE2EConfig{
		PackingPolicy: packingPolicyVeryBad,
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
	setup, schedules := newRepackE2ESetup(t, cfg, rand.New(rand.NewPCG(7, 8)))
	// very_bad emits no schedule: every per-block schedule entry must be nil.
	for i, s := range schedules {
		if s != nil {
			t.Fatalf("very_bad must emit no schedule, block %d has one", i)
		}
	}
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
// the cross_worker packing emits exactly one non-nil schedule per emitted block
// (the schedule the deterministic-prebuilt executor consumes), exercising the
// windowed feeder on the cross-worker path.
func TestRepackE2ESetupCrossWorkerEmitsSchedulePerBlock(t *testing.T) {
	cfg := smallRepackE2EConfig()
	cfg.PackingPolicy = packingPolicyCrossWorker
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
