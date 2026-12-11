package microbench

import (
	"crypto/ecdsa"
	"encoding/csv"
	"io"
	"math/big"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/consensus/dummy"
	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	cparams "github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/upgrade/ap3"
	"github.com/ava-labs/avalanchego/tests/microbench/contracts"
	"github.com/ava-labs/avalanchego/tests/repack"
	"github.com/ava-labs/libevm/accounts/abi"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/crypto"
)

// crossWorkerCase is a self-contained end-to-end setup that builds a chain of
// repacked blocks using the CrossWorkerConflictPolicy and captures the matching
// schedule for each emitted block. The schedules are then fed into the
// prebuilt-schedule deterministic executor on a fresh chain to verify that:
//
//   - the schedules pass the executor's parser (well-formedness from the policy
//     matches the executor's expectations)
//   - per-block receipts produced by the prebuilt executor match those produced
//     by the algorithmic deterministic executor (semantic equivalence)
//   - no re-executions are reported by the prebuilt executor, which is the
//     no-re-execution contract the policy's fixed validation budget depends on
type crossWorkerCase struct {
	gspec    *core.Genesis
	deploy   []*types.Block
	bench    []*types.Block
	schedule []*blockexecutor.Schedule
	// packed holds, per benchmark block, the policy's placement of its
	// transactions and the metadata it placed them by.
	packed []*repack.PackedBlock
}

func newCrossWorkerCase(t *testing.T, numContracts, txnsPerBlock, txBlocks int, op OperationType, workers uint64, perWorkerGas uint64, blockGasLimit uint64) *crossWorkerCase {
	t.Helper()
	// cw_baseline is the cross-worker baseline config (the standalone
	// CrossWorkerConflictPolicy was removed as an exact special case).
	policy, err := repack.NewPolicyByName("cw_baseline", repack.Constraints{
		Workers:          workers,
		GasLimit:         perWorkerGas,
		LookaheadBatches: 1,
	})
	if err != nil {
		t.Fatalf("new cross-worker policy: %v", err)
	}
	return buildRepackCase(t, policy, numContracts, txnsPerBlock, txBlocks, op, perWorkerGas, blockGasLimit)
}

// newConflictAwareCase mirrors newCrossWorkerCase but drives the
// ConflictAwarePolicy, whose schedules place each tx's V on the same worker as
// its E.
func newConflictAwareCase(t *testing.T, numContracts, txnsPerBlock, txBlocks int, op OperationType, workers uint64, perWorkerGas uint64, blockGasLimit uint64) *crossWorkerCase {
	t.Helper()
	policy, err := repack.NewConflictAwarePolicy(repack.Constraints{
		Workers:          workers,
		GasLimit:         perWorkerGas,
		LookaheadBatches: 1,
	})
	if err != nil {
		t.Fatalf("new conflict-aware policy: %v", err)
	}
	return buildRepackCase(t, policy, numContracts, txnsPerBlock, txBlocks, op, perWorkerGas, blockGasLimit)
}

// buildRepackCase runs the given policy over a generated tx workload and
// captures the emitted blocks and their matching schedules for prebuilt-executor
// replay.
func buildRepackCase(t *testing.T, policy repack.Policy, numContracts, txnsPerBlock, txBlocks int, op OperationType, perWorkerGas uint64, blockGasLimit uint64) *crossWorkerCase {
	t.Helper()
	rng := rand.New(rand.NewPCG(101, 202))

	numTxns := txnsPerBlock * txBlocks
	numAllKeys := numContracts + numTxns
	keys := make([]*ecdsa.PrivateKey, numAllKeys)
	for i := range keys {
		k, err := crypto.GenerateKey()
		if err != nil {
			t.Fatalf("generate key %d: %v", i, err)
		}
		keys[i] = k
	}
	deployerKeys := keys[:numContracts]
	senderKeys := keys[numContracts:]

	contractAddrs := make([]common.Address, numContracts)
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
		GasLimit: blockGasLimit,
		BaseFee:  big.NewInt(ap3.InitialBaseFee),
	}
	parsedABI, err := abi.JSON(strings.NewReader(contracts.BenchmarkStorageMetaData.ABI))
	if err != nil {
		t.Fatalf("parse ABI: %v", err)
	}

	engine := dummy.NewCoinbaseFaker()
	signer := types.LatestSigner(gspec.Config)
	gasPrice := new(big.Int).Mul(big.NewInt(1000), big.NewInt(ap3.InitialBaseFee))
	bytecode := common.FromHex(contracts.BenchmarkStorageMetaData.Bin)
	callCfg := Config{Operation: op}

	contractPlan := make([]int, numTxns)
	keyPlan := make([][]int, numTxns)
	// 16 keys to draw from per contract; small spread to encourage some conflicts.
	const numKeys = 16
	const keysPerTx = 2
	for tx := range contractPlan {
		contractPlan[tx] = rng.IntN(numContracts)
		keyPlan[tx] = sampleKeys(rng, numKeys, keysPerTx)
	}

	const contractDeployPerBlock = 30
	numContractBlocks := (numContracts + contractDeployPerBlock - 1) / contractDeployPerBlock
	_, deployBlocks, _, err := core.GenerateChainWithGenesis(gspec, engine, numContractBlocks, 60,
		func(blockIdx int, bg *core.BlockGen) {
			for i := 0; i < contractDeployPerBlock && blockIdx*contractDeployPerBlock+i < numContracts; i++ {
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
	if err != nil {
		t.Fatalf("GenerateChainWithGenesis: %v", err)
	}

	setupChain, err := core.NewBlockChain(rawdb.NewMemoryDatabase(), core.DefaultCacheConfig, gspec, engine, vm.Config{}, common.Hash{}, false)
	if err != nil {
		t.Fatalf("NewBlockChain for setup: %v", err)
	}
	defer setupChain.Stop()
	if _, err := setupChain.InsertChain(deployBlocks); err != nil {
		t.Fatalf("InsertChain deploy: %v", err)
	}
	for _, b := range deployBlocks {
		if err := setupChain.Accept(b); err != nil {
			t.Fatalf("accept deploy block %d: %v", b.NumberU64(), err)
		}
	}

	parent := gspec.ToBlock()
	if len(deployBlocks) > 0 {
		parent = deployBlocks[len(deployBlocks)-1]
	}

	txnBatchBuilder, err := repack.NewChainTxnBatchBuilder(
		gspec.Config, setupChain, parent, engine, policy, 1, nil,
	)
	if err != nil {
		t.Fatalf("new chain txn batch builder: %v", err)
	}
	defer func() {
		if err := txnBatchBuilder.Close(); err != nil {
			t.Fatalf("close txn batch builder: %v", err)
		}
	}()

	var (
		benchBlocks []*types.Block
		schedules   []*blockexecutor.Schedule
		packed      []*repack.PackedBlock
	)
	collect := func(emitted []*repack.EmittedBlock) {
		for _, eb := range emitted {
			if eb.Schedule == nil {
				t.Fatalf("CrossWorkerConflictPolicy emitted block %d without a schedule", eb.Block.NumberU64())
			}
			benchBlocks = append(benchBlocks, eb.Block)
			schedules = append(schedules, eb.Schedule)
			packed = append(packed, eb.Packed)
		}
	}
	for txIdx := 0; txIdx < numTxns; txIdx++ {
		calldata, err := packCalldata(parsedABI, callCfg, keyPlan[txIdx])
		if err != nil {
			t.Fatalf("pack calldata tx %d: %v", txIdx, err)
		}
		tx, err := types.SignTx(
			types.NewTransaction(
				0, contractAddrs[contractPlan[txIdx]], common.Big1,
				perWorkerGas/2, gasPrice, calldata,
			),
			signer, senderKeys[txIdx],
		)
		if err != nil {
			t.Fatalf("sign benchmark tx %d: %v", txIdx, err)
		}
		emitted, err := txnBatchBuilder.ProcessTx(tx, 0, txIdx)
		if err != nil {
			t.Fatalf("ProcessTx %d: %v", txIdx, err)
		}
		collect(emitted)
	}
	emitted, err := txnBatchBuilder.EndTxnBatch(0)
	if err != nil {
		t.Fatalf("EndTxnBatch: %v", err)
	}
	collect(emitted)
	emitted, err = txnBatchBuilder.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	collect(emitted)

	if len(benchBlocks) == 0 {
		t.Fatalf("expected at least one benchmark block, got 0")
	}
	if len(benchBlocks) != len(schedules) {
		t.Fatalf("block/schedule count mismatch: %d blocks vs %d schedules", len(benchBlocks), len(schedules))
	}

	return &crossWorkerCase{
		gspec:    gspec,
		deploy:   deployBlocks,
		bench:    benchBlocks,
		schedule: schedules,
		packed:   packed,
	}
}

func runChainWithVMConfig(t *testing.T, c *crossWorkerCase, vmCfg vm.Config, beforeBenchBlock func(blockIdx int), beforeDeployBlock func(blockIdx int)) types.Receipts {
	t.Helper()
	engine := dummy.NewCoinbaseFaker()
	chain, err := core.NewBlockChain(
		rawdb.NewMemoryDatabase(), core.DefaultCacheConfig, c.gspec, engine, vmCfg, common.Hash{}, false,
	)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer chain.Stop()
	// Insert deploy blocks one at a time so the caller (if any) can install
	// a per-block schedule before each insert — the prebuilt executor
	// configuration requires a schedule per block, including deploys.
	for i, block := range c.deploy {
		if beforeDeployBlock != nil {
			beforeDeployBlock(i)
		}
		if _, err := chain.InsertChain([]*types.Block{block}); err != nil {
			t.Fatalf("InsertChain deploy block %d (height %d): %v", i, block.NumberU64(), err)
		}
	}
	var allReceipts types.Receipts
	for i, block := range c.bench {
		if beforeBenchBlock != nil {
			beforeBenchBlock(i)
		}
		if _, err := chain.InsertChain([]*types.Block{block}); err != nil {
			t.Fatalf("InsertChain bench block %d (height %d): %v", i, block.NumberU64(), err)
		}
		blockReceipts := chain.GetReceiptsByHash(block.Hash())
		if len(blockReceipts) != block.Transactions().Len() {
			t.Fatalf("bench block %d: expected %d receipts, got %d", block.NumberU64(), block.Transactions().Len(), len(blockReceipts))
		}
		allReceipts = append(allReceipts, blockReceipts...)
	}
	return allReceipts
}

// sequentialScheduleForBlock builds a trivial single-worker schedule that the
// prebuilt-schedule executor accepts for any block. Used for the test's deploy
// blocks (which were not produced by CrossWorkerConflictPolicy and so do not
// carry their own schedule). Every E(i) is reserved using tx.Gas() as an
// upper bound on actual consumption so the executor's Rule 1 advance is never
// asked to step backwards.
func sequentialScheduleForBlock(block *types.Block) *blockexecutor.Schedule {
	txs := block.Transactions()
	placements := make([]blockexecutor.TxPlacement, len(txs))
	var gas uint64
	for i, tx := range txs {
		execStart := gas
		validateStart := execStart + tx.Gas()
		placements[i] = blockexecutor.TxPlacement{
			Execute:  blockexecutor.TaskSlot{Gas: execStart, WorkerID: 0},
			Validate: blockexecutor.TaskSlot{Gas: validateStart, WorkerID: 0},
		}
		gas = validateStart + 1
	}
	return &blockexecutor.Schedule{Txs: placements}
}

func TestCrossWorkerPolicySchedulesRunOnPrebuiltExecutor(t *testing.T) {
	// Small contention surface: 2 contracts × 16 keys, write-only ops, 4
	// blocks × 32 txs each, gives enough mix of conflicting and independent
	// transactions to exercise the cross-worker conflict gate.
	c := newCrossWorkerCase(
		t,
		/*contracts=*/ 2,
		/*txnsPerBlock=*/ 32,
		/*txBlocks=*/ 4,
		/*op=*/ WriteOnly,
		/*workers=*/ 2,
		/*perWorkerGas=*/ 1_000_000,
		/*blockGasLimit=*/ 2_000_000,
	)

	// Reference: algorithmic deterministic executor consumes the same
	// blocks (it ignores any installed schedule) and produces receipts via
	// its own scheduling. Its receipts are the ground truth.
	refVMCfg := vm.Config{
		ParallelExecutionType:    blockexecutor.Factory(blockexecutor.NewDeterministicExecutorFactory),
		ParallelExecutionWorkers: 2,
		ParallelTxnStateType:     parallel.TxnStateFactoryByType(parallel.TxnStateTypeDelta),
	}
	refReceipts := runChainWithVMConfig(t, c, refVMCfg, nil, nil)

	// Save any global schedule that some other test in this binary may have
	// installed, restore on exit.
	prev := blockexecutor.SetCurrentSchedule(nil)
	defer blockexecutor.SetCurrentSchedule(prev)

	// Prebuilt: install the policy's schedule before each block insert so
	// the factory takeCurrentSchedule call consumes the matching schedule.
	// Deploy blocks were not produced by the cross-worker policy, so they
	// get a trivial single-worker sequential schedule.
	prebuiltVMCfg := vm.Config{
		ParallelExecutionType:    blockexecutor.Factory(blockexecutor.NewDeterministicPrebuiltExecutorFactory),
		ParallelExecutionWorkers: 2,
		ParallelTxnStateType:     parallel.TxnStateFactoryByType(parallel.TxnStateTypeDelta),
	}
	// Reset the global tx-reexecution counter; the policy's correctness
	// contract requires zero re-executions under its emitted schedules
	// (the per-tx fixed validation budget assumes no re-exec). Read it back
	// after the run and assert no re-execution occurred.
	core.ClearStats()
	prebuiltReceipts := runChainWithVMConfig(t, c, prebuiltVMCfg,
		func(blockIdx int) {
			blockexecutor.SetCurrentSchedule(c.schedule[blockIdx])
		},
		func(blockIdx int) {
			blockexecutor.SetCurrentSchedule(sequentialScheduleForBlock(c.deploy[blockIdx]))
		},
	)
	if reexec := reexecutionCount(); reexec != 0 {
		t.Fatalf("expected 0 re-executions under prebuilt schedule, got %d", reexec)
	}

	if len(refReceipts) != len(prebuiltReceipts) {
		t.Fatalf("receipt count mismatch: ref=%d prebuilt=%d", len(refReceipts), len(prebuiltReceipts))
	}
	for i := range refReceipts {
		ref := refReceipts[i]
		got := prebuiltReceipts[i]
		if ref.TxHash != got.TxHash {
			t.Fatalf("receipt %d: TxHash mismatch ref=%s prebuilt=%s", i, ref.TxHash, got.TxHash)
		}
		if ref.Status != got.Status {
			t.Fatalf("receipt %d (%s): Status mismatch ref=%d prebuilt=%d", i, ref.TxHash, ref.Status, got.Status)
		}
		if ref.GasUsed != got.GasUsed {
			t.Fatalf("receipt %d (%s): GasUsed mismatch ref=%d prebuilt=%d", i, ref.TxHash, ref.GasUsed, got.GasUsed)
		}
		if ref.CumulativeGasUsed != got.CumulativeGasUsed {
			t.Fatalf("receipt %d (%s): CumulativeGasUsed mismatch ref=%d prebuilt=%d", i, ref.TxHash, ref.CumulativeGasUsed, got.CumulativeGasUsed)
		}
	}
}

func TestCrossWorkerPolicyAllIndependentBlocksRunOnPrebuiltExecutor(t *testing.T) {
	// All transactions target distinct contracts → no conflicts at all. The
	// policy should spread them across workers and the prebuilt executor
	// should run them in parallel without any inter-worker waits.
	c := newCrossWorkerCase(
		t,
		/*contracts=*/ 64,
		/*txnsPerBlock=*/ 16,
		/*txBlocks=*/ 2,
		/*op=*/ ReadOnly,
		/*workers=*/ 4,
		/*perWorkerGas=*/ 500_000,
		/*blockGasLimit=*/ 2_000_000,
	)

	prev := blockexecutor.SetCurrentSchedule(nil)
	defer blockexecutor.SetCurrentSchedule(prev)

	prebuiltVMCfg := vm.Config{
		ParallelExecutionType:    blockexecutor.Factory(blockexecutor.NewDeterministicPrebuiltExecutorFactory),
		ParallelExecutionWorkers: 4,
		ParallelTxnStateType:     parallel.TxnStateFactoryByType(parallel.TxnStateTypeDelta),
	}
	// Reset the global reexecution counter — see the conflict test above for
	// rationale. With no conflicts and the prebuilt schedule, the executor
	// must not trigger any validation re-runs.
	core.ClearStats()
	prebuiltReceipts := runChainWithVMConfig(t, c, prebuiltVMCfg,
		func(blockIdx int) {
			blockexecutor.SetCurrentSchedule(c.schedule[blockIdx])
		},
		func(blockIdx int) {
			blockexecutor.SetCurrentSchedule(sequentialScheduleForBlock(c.deploy[blockIdx]))
		},
	)
	if reexec := reexecutionCount(); reexec != 0 {
		t.Fatalf("expected 0 re-executions under prebuilt schedule, got %d", reexec)
	}

	for i, rcpt := range prebuiltReceipts {
		if rcpt.Status != types.ReceiptStatusSuccessful {
			t.Fatalf("receipt %d: expected success, got status %d", i, rcpt.Status)
		}
	}

	// E and V are scheduled independently per the cross-worker policy, so V
	// is free to land on a different worker than E (the executor's Rule 3
	// runtime check handles the cross-worker handoff). The schedules just
	// need to parse and run successfully — already verified by the
	// InsertChain path above. No further per-tx invariant assertions.
}

// reexecutionCount returns the global tx re-execution counter recorded by
// the parallel state processor since the last core.ClearStats() call.
// core.ReportStats returns the executor metric tuple; the 4th is the reexec count.
func reexecutionCount() int64 {
	_, _, _, reexec, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _ := core.ReportStats()
	return reexec
}

// TestRepackSchedulesAreLaidOutOnDeferringClock checks, on real contract
// transactions, that the metadata the builder captures reports the gas the
// deterministic executors defer (intrinsic gas beyond what it puts on the
// clock, and SSTORE gas beyond that of three SLOADs), and that the schedule-emitting policies
// lay the block out accordingly: an execution task takes only the room on its
// worker's clock that advances the clock, and the deferred gas counts against
// the worker's gas limit instead. TestRepackClockGasMatchesWorkerClock checks
// that metadata against what an executor's worker does, and the replay tests
// above run such schedules on the prebuilt executor.
func TestRepackSchedulesAreLaidOutOnDeferringClock(t *testing.T) {
	const (
		workers      = 2
		perWorkerGas = uint64(1_000_000)
	)
	for _, tc := range []struct {
		name    string
		newCase func(t *testing.T, numContracts, txnsPerBlock, txBlocks int, op OperationType, workers uint64, perWorkerGas uint64, blockGasLimit uint64) *crossWorkerCase
	}{
		{name: "cross-worker", newCase: newCrossWorkerCase},
		{name: "conflict-aware", newCase: newConflictAwareCase},
	} {
		for _, op := range []struct {
			name   string
			op     OperationType
			writes bool
		}{
			{name: "writes", op: WriteOnly, writes: true},
			{name: "reads", op: ReadOnly, writes: false},
		} {
			t.Run(tc.name+"/"+op.name, func(t *testing.T) {
				c := tc.newCase(t, 8, 32, 2, op.op, workers, perWorkerGas, workers*perWorkerGas)
				if len(c.packed) != len(c.bench) {
					t.Fatalf("%d packed blocks for %d benchmark blocks", len(c.packed), len(c.bench))
				}
				// An SSTORE defers gas only where it costs more than three
				// SLOADs: where it sets a slot that was zero, or changes a warm
				// one. A cold one that changes a slot that was not zero, at
				// 5,000 gas, defers nothing.
				var sstoreDeferringTxs int
				for i, block := range c.packed {
					// Validate tasks take the gas the executor charges them.
					if got := c.schedule[i].ValidationGas; got != blockexecutor.ValidationClockGas {
						t.Fatalf("block %d: schedule's validation gas %d, want %d", i, got, blockexecutor.ValidationClockGas)
					}
					for _, tx := range block.Txs {
						if got := tx.Validate.EndGas - tx.Validate.StartGas; got != blockexecutor.ValidationClockGas {
							t.Fatalf("block %d: a validate task spans %d on the clock, want %d", i, got, blockexecutor.ValidationClockGas)
						}
					}
					rules := c.gspec.Config.Rules(c.bench[i].Number(), cparams.IsMergeTODO, c.bench[i].Time())
					var usedGas, deferredGas uint64
					for _, tx := range block.Txs {
						meta, gasLimit := tx.Candidate.Metadata, tx.Candidate.Tx.Gas()
						usedGas += meta.EffectiveGas(gasLimit)
						deferredGas += meta.EffectiveDeferredGas()
						if meta.DeferredGas > meta.GasUsed {
							t.Fatalf("block %d: tx defers %d of the %d gas it uses", i, meta.DeferredGas, meta.GasUsed)
						}
						// Every transaction defers its intrinsic gas beyond what it
						// puts on the clock. These have no access list and call
						// contracts, so they run code.
						if n := len(tx.Candidate.Tx.AccessList()); n != 0 {
							t.Fatalf("block %d: a transaction has an access list of %d tuples", i, n)
						}
						intrinsicGas, err := core.IntrinsicGas(tx.Candidate.Tx.Data(), nil, tx.Candidate.Tx.To() == nil, rules)
						if err != nil {
							t.Fatalf("block %d: intrinsic gas: %v", i, err)
						}
						intrinsicDeferredGas := intrinsicGas - parallel.IntrinsicClockGas(intrinsicGas, 0, 0, true)
						switch {
						case meta.DeferredGas < intrinsicDeferredGas:
							t.Fatalf("block %d: a transaction defers %d gas, less than the %d of its intrinsic gas", i, meta.DeferredGas, intrinsicDeferredGas)
						case meta.DeferredGas == intrinsicDeferredGas:
						case op.writes:
							sstoreDeferringTxs++
						default:
							t.Fatalf("block %d: a transaction that only reads storage defers %d gas, want the %d of its intrinsic gas", i, meta.DeferredGas, intrinsicDeferredGas)
						}
						if got, want := tx.Execute.EndGas-tx.Execute.StartGas, meta.GasUsed-meta.DeferredGas; got != want {
							t.Fatalf("block %d: execution task spans %d on the clock, want gas used %d less deferred %d = %d",
								i, got, meta.GasUsed, meta.DeferredGas, want)
						}
					}
					// Storage writes are where much of these transactions' gas goes.
					if op.writes && 4*deferredGas < usedGas {
						t.Fatalf("block %d: only %d of %d gas is deferred", i, deferredGas, usedGas)
					}
					// Where each worker's clock ends: the end of its last task.
					clockEnd := make([]uint64, len(block.QueueGasUsed))
					for _, tx := range block.Txs {
						clockEnd[tx.Execute.WorkerID] = max(clockEnd[tx.Execute.WorkerID], tx.Execute.EndGas)
						clockEnd[tx.Validate.WorkerID] = max(clockEnd[tx.Validate.WorkerID], tx.Validate.EndGas)
					}
					var scheduledGas uint64
					for w := range clockEnd {
						used := clockEnd[w] + block.QueueDeferredGas[w]
						if used > block.GasLimit {
							t.Fatalf("block %d worker %d: clock %d + deferred %d is over the gas limit %d",
								i, w, clockEnd[w], block.QueueDeferredGas[w], block.GasLimit)
						}
						scheduledGas += used
					}
					// What the block's transactions cost fits what the schedule holds for them.
					if got := c.bench[i].GasUsed(); got > scheduledGas {
						t.Fatalf("block %d: gas used %d is over the %d the schedule holds on its workers", i, got, scheduledGas)
					}
				}
				if op.writes && sstoreDeferringTxs == 0 {
					t.Fatalf("no transaction that writes storage defers SSTORE gas")
				}
			})
		}
	}
}

// taskTraceFileEnv makes the deterministic executors record each task's span
// on its worker's clock (blockexecutor/task_trace.go).
const taskTraceFileEnv = "CORETH_PARALLEL_TASK_TRACE_FILE"

// workerClockTraceFile creates, once, the file this test binary has the
// executors write their task traces to. The executors open the trace file once
// per process, so it is one file for the whole run; TestMain removes it.
var (
	workerClockTraceOnce sync.Once
	workerClockTracePath string
	workerClockTraceErr  error
)

func workerClockTraceFile() (string, error) {
	workerClockTraceOnce.Do(func() {
		f, err := os.CreateTemp("", "microbench-task-trace-*.csv")
		if err != nil {
			workerClockTraceErr = err
			return
		}
		workerClockTracePath, workerClockTraceErr = f.Name(), f.Close()
	})
	return workerClockTracePath, workerClockTraceErr
}

// removeWorkerClockTraceFile removes the trace file if a test created one.
func removeWorkerClockTraceFile() {
	if workerClockTracePath != "" {
		_ = os.Remove(workerClockTracePath)
	}
}

// traceWorkerClocks turns task tracing on for the rest of the test. It returns
// the trace file and how long it is already, so that the caller can read the
// rows its own blocks add. A test is skipped when tracing is already directed
// to a file from outside: other processes may be writing to that one too.
func traceWorkerClocks(t *testing.T) (string, int64) {
	t.Helper()
	if external := os.Getenv(taskTraceFileEnv); external != "" {
		t.Skipf("%s is set to %s; not reading a trace file this test does not own", taskTraceFileEnv, external)
	}
	path, err := workerClockTraceFile()
	if err != nil {
		t.Fatalf("create task trace file: %v", err)
	}
	t.Setenv(taskTraceFileEnv, path)
	var offset int64
	if info, err := os.Stat(path); err == nil {
		offset = info.Size()
	}
	return path, offset
}

type blockTx struct {
	block   uint64
	txIndex int
}

// executionClockAdvances reads, from the task trace rows after offset, how far
// each transaction's execution advanced its worker's clock. For a transaction
// that was executed again it is the last execution, the one that committed.
func executionClockAdvances(t *testing.T, path string, offset int64) map[blockTx]uint64 {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open task trace: %v", err)
	}
	defer f.Close()
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		t.Fatalf("seek task trace: %v", err)
	}
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatalf("read task trace: %v", err)
	}
	// block_number, worker, kind, tx_index, incarnation, claim_gas, end_gas, ...
	advances := make(map[blockTx]uint64)
	incarnations := make(map[blockTx]uint64)
	for _, row := range rows {
		if len(row) < 13 || row[2] != string(rune(blockexecutor.TaskTraceKindExecute)) || row[12] != blockexecutor.TaskTraceFlagOK {
			continue
		}
		var fields [5]uint64
		for i, col := range []int{0, 3, 4, 5, 6} {
			if fields[i], err = strconv.ParseUint(row[col], 10, 64); err != nil {
				t.Fatalf("task trace row %q: %v", row, err)
			}
		}
		key := blockTx{block: fields[0], txIndex: int(fields[1])}
		if _, seen := advances[key]; seen && fields[2] < incarnations[key] {
			continue
		}
		incarnations[key] = fields[2]
		advances[key] = fields[4] - fields[3]
	}
	return advances
}

// TestRepackClockGasMatchesWorkerClock checks the metadata the policies lay a
// block out by against an executor: the room an execution task is given on its
// worker's clock is exactly how far a deterministic executor's worker clock
// advances when it executes the transaction. Too little room and the schedule
// cannot be replayed; too much and workers idle through the difference.
func TestRepackClockGasMatchesWorkerClock(t *testing.T) {
	for _, op := range []struct {
		name string
		op   OperationType
	}{
		{name: "writes", op: WriteOnly},
		{name: "reads", op: ReadOnly},
	} {
		t.Run(op.name, func(t *testing.T) {
			c := newCrossWorkerCase(t, 8, 32, 2, op.op, 2, 1_000_000, 2_000_000)
			path, offset := traceWorkerClocks(t)
			runChainWithVMConfig(t, c, vm.Config{
				ParallelExecutionType:    blockexecutor.Factory(blockexecutor.NewDeterministicExecutorFactory),
				ParallelExecutionWorkers: 2,
				ParallelTxnStateType:     parallel.TxnStateFactoryByType(parallel.TxnStateTypeDelta),
			}, nil, nil)
			advances := executionClockAdvances(t, path, offset)

			checked := 0
			for i, block := range c.packed {
				txIndex := make(map[common.Hash]int)
				for j, tx := range c.bench[i].Transactions() {
					txIndex[tx.Hash()] = j
				}
				for _, tx := range block.Txs {
					j, ok := txIndex[tx.Candidate.Tx.Hash()]
					if !ok {
						t.Fatalf("block %d: packed transaction %s is not in the block", i, tx.Candidate.Tx.Hash())
					}
					got, ok := advances[blockTx{block: c.bench[i].NumberU64(), txIndex: j}]
					if !ok {
						t.Fatalf("block %d tx %d: no execution in the task trace", i, j)
					}
					meta := tx.Candidate.Metadata
					if want := meta.ClockGas(tx.Candidate.Tx.Gas()); got != want {
						t.Fatalf("block %d tx %d: the worker's clock advanced by %d, the policy placed it with clock gas %d (gas used %d, deferred %d)",
							i, j, got, want, meta.GasUsed, meta.DeferredGas)
					}
					checked++
				}
			}
			if checked == 0 {
				t.Fatalf("no transaction was checked")
			}
		})
	}
}
