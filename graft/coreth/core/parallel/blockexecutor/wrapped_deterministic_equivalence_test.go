package blockexecutor

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	coreparams "github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/crypto"
	"github.com/ava-labs/libevm/libevm/stateconf"
	"github.com/holiman/uint256"
)

// These tests check that the executors built on the generic deterministic
// scheduler wrapper reproduce the schedules of the hand-written deterministic
// executors task for task: the same worker runs the same task (and
// incarnation) from the same claim gas to the same end gas with the same
// outcome, and skip-aheads jump between the same clocks. Wall-clock timing is
// perturbed with random sleeps so that schedule differences cannot hide
// behind a lucky interleaving.

var (
	wrapEqContract = common.HexToAddress("0x00000000000000000000000000000000000000cc")
	wrapEqHot      = common.HexToAddress("0x00000000000000000000000000000000000000dd")
)

// wrapEqWorkload is a synthetic block over a key-value contract. Every
// transaction reads and writes slots chosen by a per-transaction RNG. What it
// writes, the gas its receipt reports, and how far it advances its worker's
// gas clock are all functions of the values it read, so an execution that
// sees different state also produces a different schedule.
type wrapEqWorkload struct {
	name    string
	txCount int
	keys    int // slot key space
	reads   int // slots read per transaction
	writes  int // slots written per transaction
	// clockSpread bounds the read-dependent clock gas an execution burns on
	// top of the TxGas pre-charge; 0 gives every execution the same clock
	// gas, which makes gas ties (and the worker-ID tie-break) common.
	clockSpread uint64
	// delta adds to a hot account's balance in every transaction, through
	// DeltaTxnState; deltaReadEvery > 0 also reads that balance first in
	// every deltaReadEvery-th transaction, which makes the deltas conflict.
	delta          bool
	deltaReadEvery int
	// failEvery > 0 marks every failEvery-th transaction's receipt failed.
	failEvery int
	// blockGasLimit is also each worker's gas budget (default 30M).
	blockGasLimit uint64
}

func wrapEqSlot(k int) common.Hash {
	return common.BigToHash(new(uint256.Int).SetUint64(uint64(k)).ToBig())
}

func (w wrapEqWorkload) txs() types.Transactions {
	txs := make(types.Transactions, w.txCount)
	for i := range txs {
		txs[i] = types.NewTx(&types.LegacyTx{Nonce: uint64(i), Gas: 200_000})
	}
	return txs
}

func (w wrapEqWorkload) seed(s *state.StateDB) {
	s.CreateAccount(wrapEqContract)
	s.SetNonce(wrapEqContract, 1)
	for k := 0; k < w.keys; k++ {
		s.SetState(wrapEqContract, wrapEqSlot(k), common.BigToHash(new(uint256.Int).SetUint64(uint64(1000+k)).ToBig()), stateconf.SkipStateKeyTransformation())
	}
	s.CreateAccount(wrapEqHot)
	s.SetNonce(wrapEqHot, 1)
	s.SetBalance(wrapEqHot, uint256.NewInt(1_000_000))
}

// apply runs transaction txIndex against txState and returns the receipt gas
// and the clock gas to burn.
func (w wrapEqWorkload) apply(txIndex int, txState parallel.TxnState) (gasUsed, clock uint64, failed bool) {
	rng := rand.New(rand.NewPCG(uint64(txIndex), 0x5eed))
	acc := uint64(txIndex) * 0x9e3779b97f4a7c15
	for r := 0; r < w.reads; r++ {
		v := txState.GetState(wrapEqContract, wrapEqSlot(rng.IntN(w.keys)), stateconf.SkipStateKeyTransformation())
		acc = acc*31 + binary.BigEndian.Uint64(v[24:])
	}
	for wr := 0; wr < w.writes; wr++ {
		var buf [16]byte
		binary.BigEndian.PutUint64(buf[:8], acc)
		binary.BigEndian.PutUint64(buf[8:], uint64(wr))
		txState.SetState(wrapEqContract, wrapEqSlot(rng.IntN(w.keys)), crypto.Keccak256Hash(buf[:]), stateconf.SkipStateKeyTransformation())
	}
	if w.delta {
		if w.deltaReadEvery > 0 && txIndex%w.deltaReadEvery == 0 {
			bal := txState.GetBalance(wrapEqHot)
			acc = acc*31 + bal.Uint64()
		}
		txState.AddBalance(wrapEqHot, uint256.NewInt(uint64(txIndex+1)))
	}
	if w.clockSpread > 0 {
		clock = acc % w.clockSpread
	}
	gasUsed = 21_000 + acc%5_000
	failed = w.failEvery > 0 && txIndex%w.failEvery == w.failEvery-1
	return gasUsed, clock, failed
}

// wrapEqPerturb injects pseudo-random sleeps into executions.
type wrapEqPerturb struct {
	mu       sync.Mutex
	rng      *rand.Rand
	maxSleep time.Duration
}

func newWrapEqPerturb(seed uint64, maxSleep time.Duration) *wrapEqPerturb {
	if maxSleep <= 0 {
		return nil
	}
	return &wrapEqPerturb{rng: rand.New(rand.NewPCG(seed, 0xd1ce)), maxSleep: maxSleep}
}

func (p *wrapEqPerturb) sleep() {
	if p == nil {
		return
	}
	p.mu.Lock()
	var d time.Duration
	if p.rng.IntN(3) == 0 { // perturb a third of the executions
		d = time.Duration(p.rng.Int64N(int64(p.maxSleep)))
	}
	p.mu.Unlock()
	if d > 0 {
		time.Sleep(d)
	}
}

func (w wrapEqWorkload) runtime(blockState parallel.BlockState, perturb *wrapEqPerturb) *Runtime {
	txs := w.txs()
	factory := parallel.NewParallelBaseTxnState
	if w.delta {
		factory = parallel.NewParallelDeltaTxnState
	}
	gasLimit := w.blockGasLimit
	if gasLimit == 0 {
		gasLimit = 30_000_000
	}
	return &Runtime{
		Txs:             txs,
		BlockState:      blockState,
		BlockGasLimit:   gasLimit,
		TxnStateFactory: factory,
		NewWorkerEVM: func(workerID int, st vm.StateDB) (*vm.EVM, error) {
			return vm.NewEVM(vm.BlockContext{
				CanTransfer: func(vm.StateDB, common.Address, *uint256.Int) bool { return true },
				Transfer:    func(vm.StateDB, common.Address, common.Address, *uint256.Int) {},
			}, vm.TxContext{}, st, coreparams.TestChainConfig, vm.Config{}), nil
		},
		ParseTx: func(txIndex int, tx *types.Transaction) (any, error) { return txIndex, nil },
		ExecuteTx: func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
			perturb.sleep()
			// Each receipt counts ethparams.TxGas of intrinsic gas.
			chargeTestIntrinsicGas(evm, true)
			gasUsed, clock, failed := w.apply(txIndex, txState)
			if clock > 0 {
				bumpTopLevelGasConsumed(evm, clock)
			}
			return &ExecutionResult{GasUsed: gasUsed, Failed: failed}, nil
		},
		BuildReceipt: func(txIndex int, txState parallel.TxnState, exec *ExecutionResult, cumulativeGasUsed uint64) *types.Receipt {
			status := types.ReceiptStatusSuccessful
			if exec.Failed {
				status = types.ReceiptStatusFailed
			}
			return &types.Receipt{
				Status:            status,
				TransactionIndex:  uint(txIndex),
				CumulativeGasUsed: cumulativeGasUsed,
				GasUsed:           exec.GasUsed,
			}
		},
		WriteBack: func() error { return blockState.WriteBack(false) },
	}
}

const (
	wrapEqSequential  = "sequential"
	wrapEqOCC         = ExecutorTypeDeterministic
	wrapEqWrappedOCC  = ExecutorTypeWrappedDeterministic
	wrapEqEagerOCC    = ExecutorTypeWrappedDeterministicEager
	wrapEqBSTM        = ExecutorTypeDeterministicBlockSTM
	wrapEqWrappedBSTM = ExecutorTypeWrappedDeterministicBlockSTM
)

type wrapEqResult struct {
	res  RunResult
	root common.Hash
}

// runWrapEq runs the workload on a fresh seeded state under the named
// executor.
func runWrapEq(t *testing.T, w wrapEqWorkload, executor string, workers int, perturb *wrapEqPerturb) wrapEqResult {
	t.Helper()
	r, err := tryWrapEq(t, w, executor, workers, perturb)
	if err != nil {
		t.Fatalf("%s w%d run: %v", executor, workers, err)
	}
	return r
}

func tryWrapEq(t *testing.T, w wrapEqWorkload, executor string, workers int, perturb *wrapEqPerturb) (wrapEqResult, error) {
	t.Helper()
	statedb := newDetTestStateDB(t, w.seed)
	txs := w.txs()
	hashes := make([]common.Hash, len(txs))
	for i, tx := range txs {
		hashes[i] = tx.Hash()
	}
	var blockState parallel.BlockState
	switch executor {
	case wrapEqSequential:
		blockState = parallel.NewStateDBLastWriterBlockState(statedb, hashes, 1, nil)
	case wrapEqOCC, wrapEqWrappedOCC, wrapEqEagerOCC:
		blockState = parallel.NewStateDBMVCCBlockState(statedb, hashes, workers, nil)
	case wrapEqBSTM, wrapEqWrappedBSTM:
		blockState = parallel.NewStateDBDeterministicBlockSTMBlockState(statedb, hashes, workers)
	default:
		t.Fatalf("unknown executor %q", executor)
	}
	rt := w.runtime(blockState, perturb)
	cfg := Config{Workers: workers}
	var (
		exec Executor
		err  error
	)
	switch executor {
	case wrapEqSequential:
		exec, err = newSequentialExecutor(rt)
	case wrapEqOCC:
		exec, err = newDeterministicTestExecutor(cfg, rt)
	case wrapEqWrappedOCC:
		exec, err = newWrappedDeterministicExecutor(cfg, rt)
	case wrapEqEagerOCC:
		var e *WrappedDeterministicExecutor
		e, err = newWrappedDeterministicExecutor(cfg, rt)
		if e != nil {
			e.eager = true
		}
		exec = e
	case wrapEqBSTM:
		exec, err = newDeterministicBlockSTMExecutor(cfg, rt)
	case wrapEqWrappedBSTM:
		exec, err = newWrappedDeterministicBlockSTMExecutor(cfg, rt)
	}
	if err != nil {
		t.Fatalf("%s constructor: %v", executor, err)
	}
	res, err := exec.Run(context.Background())
	if err != nil {
		return wrapEqResult{}, err
	}
	return wrapEqResult{res: res, root: statedb.IntermediateRoot(false)}, nil
}

// scheduleRows renders a run's task traces without their wall-clock fields.
// The tracer concatenates per-worker buffers in worker order, and each buffer
// is in the worker's task order, so a deterministic schedule renders to the
// same rows every time.
func scheduleRows(traces []TaskTrace) []string {
	rows := make([]string, len(traces))
	for i, tr := range traces {
		rows[i] = fmt.Sprintf("w%d %c tx%d inc%d gas[%d,%d] used%d reads%d %s data%d r(%d,%d,%d) w(%d,%d)",
			tr.Worker, tr.Kind, tr.TxIndex, tr.Incarnation, tr.ClaimGas, tr.EndGas, tr.GasUsed, tr.Reads, tr.Flag,
			tr.DataLen, tr.ReadAccts, tr.ReadObjs, tr.CodeAccts, tr.WriteAccts, tr.WriteObjs)
	}
	return rows
}

func requireSameSchedule(t *testing.T, label string, want, got []TaskTrace) {
	t.Helper()
	wantRows, gotRows := scheduleRows(want), scheduleRows(got)
	for i := 0; i < len(wantRows) && i < len(gotRows); i++ {
		if wantRows[i] != gotRows[i] {
			t.Fatalf("%s: schedules diverge at row %d of %d/%d:\nwant %s\ngot  %s", label, i, len(wantRows), len(gotRows), wantRows[i], gotRows[i])
		}
	}
	if len(wantRows) != len(gotRows) {
		t.Fatalf("%s: schedule lengths differ: want %d rows, got %d", label, len(wantRows), len(gotRows))
	}
}

// requireSameOutcome compares final state and receipts.
func requireSameOutcome(t *testing.T, label string, want, got wrapEqResult) {
	t.Helper()
	if want.root != got.root {
		t.Fatalf("%s: state roots differ: want %v got %v", label, want.root, got.root)
	}
	if len(want.res.Receipts) != len(got.res.Receipts) {
		t.Fatalf("%s: receipt counts differ: %d vs %d", label, len(want.res.Receipts), len(got.res.Receipts))
	}
	for i := range want.res.Receipts {
		w, g := want.res.Receipts[i], got.res.Receipts[i]
		if w.GasUsed != g.GasUsed || w.CumulativeGasUsed != g.CumulativeGasUsed || w.Status != g.Status {
			t.Fatalf("%s: receipt %d differs: want (gas %d cum %d status %d) got (gas %d cum %d status %d)",
				label, i, w.GasUsed, w.CumulativeGasUsed, w.Status, g.GasUsed, g.CumulativeGasUsed, g.Status)
		}
	}
}

func requireSameReexecCounts(t *testing.T, label string, want, got wrapEqResult) {
	t.Helper()
	if len(want.res.ReexecCounts) != len(got.res.ReexecCounts) {
		t.Fatalf("%s: re-execution count lengths differ: %d vs %d", label, len(want.res.ReexecCounts), len(got.res.ReexecCounts))
	}
	for i := range want.res.ReexecCounts {
		if want.res.ReexecCounts[i] != got.res.ReexecCounts[i] {
			t.Fatalf("%s: tx %d re-execution count differs: want %d got %d", label, i, want.res.ReexecCounts[i], got.res.ReexecCounts[i])
		}
	}
}

func wrapEqWorkloads() []wrapEqWorkload {
	return []wrapEqWorkload{
		// One hot slot: every transaction conflicts with every other.
		{name: "hot-slot", txCount: 24, keys: 1, reads: 1, writes: 1, clockSpread: 4_000},
		// Same, with identical clock gas everywhere: ties on every claim.
		{name: "hot-slot-ties", txCount: 24, keys: 1, reads: 1, writes: 1},
		// Sparse conflicts with read-dependent gas.
		{name: "kv-sparse", txCount: 64, keys: 64, reads: 3, writes: 2, clockSpread: 20_000},
		// Dense conflicts: many aborts, estimates, and blocked executions.
		{name: "kv-dense", txCount: 64, keys: 6, reads: 2, writes: 2, clockSpread: 9_000},
		// Balance deltas, a third of them read-then-add (conflicting).
		{name: "delta", txCount: 40, keys: 16, reads: 1, writes: 1, clockSpread: 6_000, delta: true, deltaReadEvery: 3},
		// Failed receipts flow through like successful ones.
		{name: "failed-receipts", txCount: 32, keys: 8, reads: 2, writes: 1, clockSpread: 5_000, failEvery: 4},
		// Fewer transactions than workers.
		{name: "tiny", txCount: 3, keys: 2, reads: 1, writes: 1, clockSpread: 1_000},
	}
}

// testWrappedMatchesHandWritten runs each workload at several worker counts on
// the hand-written executor once, unperturbed, and on the wrapped executor
// under several wall-clock perturbations, and requires identical schedules
// and outcomes. It returns per-flag counts over the reference runs so callers
// can check the workloads exercised the interesting paths.
func testWrappedMatchesHandWritten(t *testing.T, reference, wrapped string) map[string]int {
	t.Setenv(taskTraceFileEnv, filepath.Join(t.TempDir(), "trace.csv"))
	flags := make(map[string]int)
	for _, w := range wrapEqWorkloads() {
		seq := runWrapEq(t, w, wrapEqSequential, 1, nil)
		for _, workers := range []int{1, 2, 3, 4, 8} {
			want := runWrapEq(t, w, reference, workers, nil)
			label := fmt.Sprintf("%s/w%d", w.name, workers)
			requireSameOutcome(t, label+" "+reference+" vs sequential", seq, want)
			if len(want.res.TaskTraces) == 0 {
				t.Fatalf("%s: tracing produced no rows", label)
			}
			for _, tr := range want.res.TaskTraces {
				flags[string(tr.Kind)+":"+tr.Flag]++
			}
			for run, maxSleep := range []time.Duration{0, 300 * time.Microsecond, 2 * time.Millisecond} {
				got := runWrapEq(t, w, wrapped, workers, newWrapEqPerturb(uint64(run*7919+workers), maxSleep))
				runLabel := fmt.Sprintf("%s run %d", label, run)
				requireSameOutcome(t, runLabel, want, got)
				requireSameReexecCounts(t, runLabel, want, got)
				requireSameSchedule(t, runLabel, want.res.TaskTraces, got.res.TaskTraces)
			}
			// The reference itself under perturbation, as a control: the
			// comparison is only meaningful if the reference is deterministic.
			again := runWrapEq(t, w, reference, workers, newWrapEqPerturb(uint64(workers), 300*time.Microsecond))
			requireSameSchedule(t, label+" reference rerun", want.res.TaskTraces, again.res.TaskTraces)
		}
	}
	return flags
}

func TestWrappedDeterministicMatchesDeterministicSchedule(t *testing.T) {
	flags := testWrappedMatchesHandWritten(t, wrapEqOCC, wrapEqWrappedOCC)
	t.Logf("reference task outcomes: %v", flags)
	if flags["V:abort"] == 0 {
		t.Fatalf("no validation re-executed: the workloads degraded to conflict-free (%v)", flags)
	}
}

// With per-worker budgets too small for the block, whether a run aborts is a
// function of the schedule (every attempt's gas stays charged to the worker
// that ran it), so the wrapped executors must abort exactly when the
// hand-written ones do. Only the decision and the error kind are compared:
// when several workers run out at once, every executor reports whichever
// error was stored first.
func TestWrappedExecutorsMatchOnWorkerBudgetExhaustion(t *testing.T) {
	for _, pair := range [][2]string{{wrapEqOCC, wrapEqWrappedOCC}, {wrapEqOCC, wrapEqEagerOCC}, {wrapEqBSTM, wrapEqWrappedBSTM}} {
		aborted, committed := 0, 0
		for _, budget := range []uint64{400_000, 800_000, 1_600_000, 3_200_000} {
			w := wrapEqWorkload{name: "budget", txCount: 48, keys: 6, reads: 2, writes: 2, clockSpread: 9_000, blockGasLimit: budget}
			for _, workers := range []int{2, 3, 4} {
				want, wantErr := tryWrapEq(t, w, pair[0], workers, nil)
				for run, maxSleep := range []time.Duration{0, 500 * time.Microsecond} {
					got, gotErr := tryWrapEq(t, w, pair[1], workers, newWrapEqPerturb(uint64(run+workers), maxSleep))
					label := fmt.Sprintf("%s vs %s budget %d w%d run %d", pair[0], pair[1], budget, workers, run)
					if (wantErr == nil) != (gotErr == nil) {
						t.Fatalf("%s: abort decision differs: %v vs %v", label, wantErr, gotErr)
					}
					if wantErr != nil {
						if !strings.Contains(wantErr.Error(), "gas limit reached") || !strings.Contains(gotErr.Error(), "gas limit reached") {
							t.Fatalf("%s: unexpected errors: %v vs %v", label, wantErr, gotErr)
						}
						continue
					}
					requireSameOutcome(t, label, want, got)
				}
				if wantErr != nil {
					aborted++
				} else {
					committed++
				}
			}
		}
		if aborted == 0 || committed == 0 {
			t.Fatalf("%s: budgets must produce both aborts and commits (aborted %d, committed %d)", pair[1], aborted, committed)
		}
	}
}

// Eager follow-ups change when a validation starts, never which worker runs
// it or at what gas.
func TestWrappedDeterministicEagerMatchesDeterministicSchedule(t *testing.T) {
	flags := testWrappedMatchesHandWritten(t, wrapEqOCC, wrapEqEagerOCC)
	if flags["V:abort"] == 0 {
		t.Fatalf("no validation re-executed: the workloads degraded to conflict-free (%v)", flags)
	}
}

func TestWrappedDeterministicBlockSTMMatchesDeterministicBlockSTMSchedule(t *testing.T) {
	flags := testWrappedMatchesHandWritten(t, wrapEqBSTM, wrapEqWrappedBSTM)
	t.Logf("reference task outcomes: %v", flags)
	for _, want := range []string{"V:abort", "E:blocked", "F:ff"} {
		if flags[want] == 0 {
			t.Fatalf("no %s event: the workloads do not exercise that path (%v)", want, flags)
		}
	}
}
