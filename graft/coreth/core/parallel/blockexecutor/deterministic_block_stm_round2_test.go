package blockexecutor

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/common"
	ethcore "github.com/ava-labs/libevm/core"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/libevm/stateconf"
	"github.com/holiman/uint256"
)

// detScheduleTrace captures every observable stream of a run for full
// schedule-determinism comparison. Ordered streams (validate claims) are
// serialized by construction (claimMu / claim order); unordered event sets
// (aborts, blocked, wakes, fast-forwards) are sorted before comparison.
type detScheduleTrace struct {
	mu             sync.Mutex
	validateClaims []string
	aborts         []string
	blocked        []string
	wakes          []string
	fastForwards   []string
}

func (tr *detScheduleTrace) install(exec *DeterministicBlockSTMExecutor) {
	exec.scheduler.onValidateClaim = func(tx int, inc uint32, pos uint64) {
		tr.mu.Lock()
		tr.validateClaims = append(tr.validateClaims, fmt.Sprintf("v:%d:%d:%d", tx, inc, pos))
		tr.mu.Unlock()
	}
	exec.scheduler.onAbort = func(tx int, inc uint32, cutoff uint64) {
		tr.mu.Lock()
		tr.aborts = append(tr.aborts, fmt.Sprintf("a:%d:%d:%d", tx, inc, cutoff))
		tr.mu.Unlock()
	}
	exec.scheduler.onBlocked = func(tx, blocker int) {
		tr.mu.Lock()
		tr.blocked = append(tr.blocked, fmt.Sprintf("b:%d:%d", tx, blocker))
		tr.mu.Unlock()
	}
	exec.scheduler.onWake = func(tx int, wake uint64) {
		tr.mu.Lock()
		tr.wakes = append(tr.wakes, fmt.Sprintf("w:%d:%d", tx, wake))
		tr.mu.Unlock()
	}
	exec.onFastForward = func(worker int, from, to uint64) {
		tr.mu.Lock()
		tr.fastForwards = append(tr.fastForwards, fmt.Sprintf("f:%d:%d:%d", worker, from, to))
		tr.mu.Unlock()
	}
}

// summary renders the trace with unordered sets sorted, plus the post-run
// publish logs and final incarnations read from the scheduler slots.
func (tr *detScheduleTrace) summary(exec *DeterministicBlockSTMExecutor) string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	sortedAborts := append([]string(nil), tr.aborts...)
	sort.Strings(sortedAborts)
	sortedBlocked := append([]string(nil), tr.blocked...)
	sort.Strings(sortedBlocked)
	sortedWakes := append([]string(nil), tr.wakes...)
	sort.Strings(sortedWakes)
	sortedFF := append([]string(nil), tr.fastForwards...)
	sort.Strings(sortedFF)

	out := fmt.Sprintf("validates=%v aborts=%v blocked=%v wakes=%v ff=%v", tr.validateClaims, sortedAborts, sortedBlocked, sortedWakes, sortedFF)
	for i := range exec.scheduler.entries {
		e := &exec.scheduler.entries[i]
		e.mu.Lock()
		log := append([]uint64(nil), e.publishLog...)
		e.mu.Unlock()
		_, inc, stamp := unpackDetSlot(e.slot.Load())
		out += fmt.Sprintf(" tx%d=pub%v,inc%d,stamp%d", i, log, inc, stamp)
	}
	return out
}

// Full schedule determinism: repeated runs with different wall-clock delays
// must reproduce every stream the doc names — publish stamps, incarnation
// counts, estimate (abort) events, validation task assignment — plus the
// dependency and fast-forward events, not merely execution assignments.
func TestDetBlockSTMExecutorFullScheduleDeterminism(t *testing.T) {
	capture := func(delayTx int, delay time.Duration) (string, string) {
		block := detRMWBlock(14)
		rec := newDetExecRecorder()
		rec.perTxGasBump = 1000
		if delay > 0 {
			rec.execHook = func(ctx context.Context, txIndex int) error {
				if txIndex == delayTx {
					time.Sleep(delay)
				}
				return nil
			}
		}
		exec, _ := buildDetBlockSTM(t, block, 4, rec)
		trace := &detScheduleTrace{}
		trace.install(exec)
		if _, err := exec.Run(context.Background()); err != nil {
			t.Fatalf("run: %v", err)
		}
		rec.mu.Lock()
		execSummary := fmt.Sprintf("calls=%v workers=%v snaps=%v", rec.execCalls, rec.execWorkers, rec.snapshotGas)
		rec.mu.Unlock()
		return trace.summary(exec), execSummary
	}

	baseTrace, baseExec := capture(-1, 0)
	for run := 0; run < 4; run++ {
		gotTrace, gotExec := capture(run%5, time.Duration(run+1)*time.Millisecond)
		if gotTrace != baseTrace {
			t.Fatalf("run %d schedule trace diverged:\nbase: %s\ngot:  %s", run, baseTrace, gotTrace)
		}
		if gotExec != baseExec {
			t.Fatalf("run %d exec streams diverged:\nbase: %s\ngot:  %s", run, baseExec, gotExec)
		}
	}
}

// The dependency lifecycle end to end through the executor: a conflict-heavy
// block must actually traverse TakePendingDep -> blockOnDependency ->
// ReadyW -> re-claim, and the blocked/wake event sets must be identical
// across delayed runs (dependency-race determinism at the executor level).
func TestDetBlockSTMExecutorDependencyLifecycle(t *testing.T) {
	capture := func(delay time.Duration) (blocked, wakes []string, final common.Hash) {
		block := detRMWBlock(16)
		rec := newDetExecRecorder()
		if delay > 0 {
			rec.execHook = func(ctx context.Context, txIndex int) error {
				if txIndex%3 == 1 {
					time.Sleep(delay)
				}
				return nil
			}
		}
		exec, statedb := buildDetBlockSTM(t, block, 4, rec)
		trace := &detScheduleTrace{}
		trace.install(exec)
		if _, err := exec.Run(context.Background()); err != nil {
			t.Fatalf("run: %v", err)
		}
		trace.mu.Lock()
		blocked = append([]string(nil), trace.blocked...)
		wakes = append([]string(nil), trace.wakes...)
		trace.mu.Unlock()
		sort.Strings(blocked)
		sort.Strings(wakes)
		return blocked, wakes, statedb.GetState(detHotAddr, detHotSlot, stateconf.SkipStateKeyTransformation())
	}

	blocked0, wakes0, final0 := capture(0)
	if len(blocked0) == 0 {
		t.Fatalf("the conflict workload must traverse the dependency path at least once (got none)")
	}
	if len(wakes0) != len(blocked0) {
		t.Fatalf("every blocked attempt must be woken exactly once: blocked=%v wakes=%v", blocked0, wakes0)
	}
	for run := 1; run <= 3; run++ {
		blocked, wakes, final := capture(time.Duration(run) * time.Millisecond)
		if fmt.Sprint(blocked) != fmt.Sprint(blocked0) || fmt.Sprint(wakes) != fmt.Sprint(wakes0) {
			t.Fatalf("run %d dependency events diverged:\nbase: %v / %v\ngot:  %v / %v", run, blocked0, wakes0, blocked, wakes)
		}
		if final != final0 {
			t.Fatalf("run %d final state diverged", run)
		}
	}
	if got := new(uint256.Int).SetBytes(final0.Bytes()).Uint64(); got != 16 {
		t.Fatalf("final counter %d, want 16", got)
	}
}

// A speculative failed application (stale nonce/balance analog) must be
// retried via the abort path and the block must succeed; the attempt's burn
// stays charged to its worker (monotone budgets, absorbed by the
// per-worker BlockGasLimit headroom).
func TestDetBlockSTMExecutorSpeculativeErrRetries(t *testing.T) {
	errStale := fmt.Errorf("synthetic stale-read failure")
	block := detRMWBlock(6)
	block.applyWithAttempt = func(txIndex, attempt int, txState parallel.TxnState) (uint64, error, bool) {
		// tx2's first attempt reads the hot slot (recording the read) and
		// then fails application; every other attempt runs the normal RMW.
		if txIndex == 2 && attempt == 1 {
			txState.GetState(detHotAddr, detHotSlot, stateconf.SkipStateKeyTransformation())
			return 0, errStale, false
		}
		cur := txState.GetState(detHotAddr, detHotSlot, stateconf.SkipStateKeyTransformation())
		next := new(uint256.Int).AddUint64(new(uint256.Int).SetBytes(cur.Bytes()), 1)
		txState.SetState(detHotAddr, detHotSlot, next.Bytes32(), stateconf.SkipStateKeyTransformation())
		return uint64(txIndex + 1), nil, false
	}
	rec := newDetExecRecorder()
	// Three workers so tx0..tx2 are claimed at gas ~0 concurrently: tx2's
	// first attempt reads the baseline slot and is invalidated by tx1's
	// publish, driving the abort -> re-execution path deterministically.
	exec, statedb := buildDetBlockSTM(t, block, 3, rec)
	res, err := exec.Run(context.Background())
	if err != nil {
		t.Fatalf("run must succeed after retrying the speculative failure: %v", err)
	}
	if len(res.Receipts) != 6 {
		t.Fatalf("receipts: %d", len(res.Receipts))
	}
	rec.mu.Lock()
	tx2Attempts := rec.execCalls[2]
	rec.mu.Unlock()
	if tx2Attempts < 2 {
		t.Fatalf("tx2 must have been re-executed after the failed attempt (attempts=%d)", tx2Attempts)
	}
	if got := new(uint256.Int).SetBytes(statedb.GetState(detHotAddr, detHotSlot, stateconf.SkipStateKeyTransformation()).Bytes()).Uint64(); got != 6 {
		t.Fatalf("final counter %d, want 6", got)
	}
}

// A pool-starved attempt (ExecuteTx's gas pool, built from the per-worker
// remaining budget, cannot cover the tx) must surface as the deterministic
// worker-budget error and must never be Recorded (rev-5 backstop).
func TestDetBlockSTMExecutorPoolStarvationBackstop(t *testing.T) {
	// The production runtime raises coreth's own sentinel — a DISTINCT
	// errors.New from libevm's, with identical text, returned unwrapped by
	// GasPool.SubGas. Both shapes must trip the backstop.
	corethShapeSentinel := errors.New("gas limit reached")
	for name, starve := range map[string]func(remaining, need uint64) error{
		"libevm-wrapped": func(remaining, need uint64) error {
			return fmt.Errorf("%w: have %d, want %d", ethcore.ErrGasLimitReached, remaining, need)
		},
		"coreth-bare": func(remaining, need uint64) error {
			return corethShapeSentinel
		},
	} {
		starveFn := starve
		t.Run(name, func(t *testing.T) {
			block := detRMWBlock(2)
			block.blockGasLimit = 70_000
			block.applyWithRemaining = func(txIndex, attempt int, txState parallel.TxnState, remainingGas uint64) (uint64, error, bool) {
				need := uint64(25_000)
				if txIndex == 1 {
					// Above tx1's pool: the budget less tx0's execution
					// pre-charge and commit bump, and tx1's own pre-charge.
					need = block.blockGasLimit - (2*parallel.IntrinsicBaseClockGas + 1) + 500
				}
				if remainingGas < need {
					return 0, starveFn(remainingGas, need), false
				}
				return 100, nil, false
			}
			exec, _ := buildDetBlockSTM(t, block, 1, nil)
			_, err := exec.Run(context.Background())
			var txErr *TxIndexedError
			if !errors.As(err, &txErr) || txErr.Index != 1 {
				t.Fatalf("expected worker-budget TxIndexedError for tx 1, got %v", err)
			}
			exec.scheduler.entries[1].mu.Lock()
			published := len(exec.scheduler.entries[1].publishLog)
			exec.scheduler.entries[1].mu.Unlock()
			if published != 0 {
				t.Fatalf("a pool-starved attempt must never be Recorded (publishes: %d)", published)
			}
		})
	}
}

// Failed-but-valid receipts (tx exhausts its own gas / reverts) must match
// the sequential reference exactly, including gas accounting and state root.
func TestDetBlockSTMExecutorFailedReceiptEquivalence(t *testing.T) {
	makeBlock := func() *detTestBlock {
		block := detRMWBlock(5)
		block.applyWithAttempt = func(txIndex, attempt int, txState parallel.TxnState) (uint64, error, bool) {
			cur := txState.GetState(detHotAddr, detHotSlot, stateconf.SkipStateKeyTransformation())
			if txIndex == 2 {
				// Failed application: reads recorded, no writes survive
				// (the EVM reverts state changes), gas still consumed.
				return 15_000, nil, true
			}
			next := new(uint256.Int).AddUint64(new(uint256.Int).SetBytes(cur.Bytes()), 1)
			txState.SetState(detHotAddr, detHotSlot, next.Bytes32(), stateconf.SkipStateKeyTransformation())
			return uint64(txIndex + 1), nil, false
		}
		return block
	}
	seqRes, seqState := runSequentialReference(t, makeBlock(), nil)
	detRes, detState, err := runDetBlockSTM(t, makeBlock(), 3, nil)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	requireReceiptsEqual(t, seqRes, detRes, 5)
	if want, got := seqState.IntermediateRoot(false), detState.IntermediateRoot(false); want != got {
		t.Fatalf("state roots diverged: %v vs %v", want, got)
	}
}

// Cross-tx lifecycle: create+write, destruct by a later tx, read-after-
// destruct, and re-create with fresh code and storage. The last-writer-wins
// reference store leaks non-balance reads after a cross-tx destruct (it has
// no read-side existence gate), so sequential equivalence is not a valid
// oracle here; instead this pins the deterministic store's documented
// semantics — destruct-gated reads return empty, canonical re-creation with
// fresh code shadows the old columns — and full determinism across runs.
func TestDetBlockSTMExecutorCrossTxDestructRecreate(t *testing.T) {
	target := common.HexToAddress("0x00000000000000000000000000000000000000cc")
	slot := common.HexToHash("0x07")
	newCode := []byte{0x60, 0x02, 0x00}
	run := func() ([4]int, common.Hash, common.Hash) {
		var observed [4]int
		block := &detTestBlock{
			txCount: 4,
			seed: func(s *state.StateDB) {
				s.CreateAccount(detHotAddr)
				s.SetNonce(detHotAddr, 1)
			},
			apply: func(txIndex int, txState parallel.TxnState) uint64 {
				switch txIndex {
				case 0:
					txState.CreateAccount(target)
					txState.SetCode(target, []byte{0x60, 0x01})
					txState.SetState(target, slot, common.HexToHash("0xaa"), stateconf.SkipStateKeyTransformation())
					txState.SetNonce(target, 1)
				case 1:
					txState.SelfDestruct(target)
				case 2:
					observed[2] = txState.GetCodeSize(target)
					txState.CreateAccount(target)
					txState.SetCode(target, newCode)
					txState.SetNonce(target, 1)
					txState.SetState(target, slot, common.HexToHash("0xbb"), stateconf.SkipStateKeyTransformation())
				case 3:
					observed[3] = txState.GetCodeSize(target)
				}
				return uint64(txIndex + 1)
			},
		}
		_, detState, err := runDetBlockSTM(t, block, 2, nil)
		if err != nil {
			t.Fatalf("run: %v", err)
		}
		return observed, detState.GetState(target, slot, stateconf.SkipStateKeyTransformation()), detState.IntermediateRoot(false)
	}

	obs, finalSlot, root := run()
	if obs[2] != 0 {
		t.Fatalf("tx2 must observe the destruct-gated empty code, got size %d", obs[2])
	}
	if obs[3] != len(newCode) {
		t.Fatalf("tx3 must observe the re-created code, got size %d", obs[3])
	}
	if finalSlot != common.HexToHash("0xbb") {
		t.Fatalf("final slot %v, want the re-created write", finalSlot)
	}
	// Deterministic across repeated runs.
	for i := 0; i < 2; i++ {
		obs2, slot2, root2 := run()
		if obs2 != obs || slot2 != finalSlot || root2 != root {
			t.Fatalf("cross-tx lifecycle run diverged: %v/%v/%v vs %v/%v/%v", obs2, slot2, root2, obs, finalSlot, root)
		}
	}
}

// Deltas combined with genuine conflicts: each tx reads the hot balance
// before adding to it, so the recorded (value, latest version) pairs are
// invalidated by concurrent publishes and aborts must occur. Equivalence
// including root, and the run must not silently degrade to conflict-free.
func TestDetBlockSTMExecutorDeltaWithAborts(t *testing.T) {
	makeBlock := func() *detTestBlock {
		return &detTestBlock{
			txCount: 10,
			delta:   true,
			seed: func(s *state.StateDB) {
				s.CreateAccount(detHotAddr)
				s.SetNonce(detHotAddr, 1)
				s.SetBalance(detHotAddr, uint256.NewInt(1_000))
			},
			apply: func(txIndex int, txState parallel.TxnState) uint64 {
				// The read materializes the balance (recording value+version)
				// before the delta write, creating real conflicts.
				cur := txState.GetBalance(detHotAddr)
				_ = cur
				txState.AddBalance(detHotAddr, uint256.NewInt(uint64(txIndex+1)))
				return 7
			},
		}
	}
	seqRes, seqState := runSequentialReference(t, makeBlock(), nil)

	exec, detState := buildDetBlockSTM(t, makeBlock(), 4, nil)
	trace := &detScheduleTrace{}
	trace.install(exec)
	detRes, err := exec.Run(context.Background())
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	requireReceiptsEqual(t, seqRes, detRes, 10)
	if want, got := seqState.GetBalance(detHotAddr), detState.GetBalance(detHotAddr); want.Cmp(got) != 0 {
		t.Fatalf("balance: want %v got %v", want, got)
	}
	if want, got := seqState.IntermediateRoot(false), detState.IntermediateRoot(false); want != got {
		t.Fatalf("state roots diverged")
	}
	trace.mu.Lock()
	aborts := len(trace.aborts)
	trace.mu.Unlock()
	if aborts == 0 {
		t.Fatalf("the read-then-delta workload must produce validation aborts; the test degraded to conflict-free")
	}
}

// State-root equivalence on the plain RMW workload (the doc's step-7
// equivalence list starts with the root, not hand-picked keys).
func TestDetBlockSTMExecutorRMWStateRoot(t *testing.T) {
	block := detRMWBlock(12)
	seqRes, seqState := runSequentialReference(t, block, nil)
	detRes, detState, err := runDetBlockSTM(t, detRMWBlock(12), 4, nil)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	requireReceiptsEqual(t, seqRes, detRes, 12)
	if want, got := seqState.IntermediateRoot(false), detState.IntermediateRoot(false); want != got {
		t.Fatalf("state roots diverged: %v vs %v", want, got)
	}
}

// Constructor guards (design step 5).
func TestDetBlockSTMExecutorConstructorGuards(t *testing.T) {
	block := detRMWBlock(2)
	statedb := newDetTestStateDB(t, block.seed)
	txs := block.txs()

	// Wrong block-state type.
	lww := parallel.NewStateDBLastWriterBlockState(statedb, block.txHashes(txs), 1, nil)
	rt := block.newRuntime(t, lww, statedb, nil)
	if _, err := newDeterministicBlockSTMExecutor(Config{Workers: 2}, rt); err == nil {
		t.Fatalf("wrong block-state type must be rejected")
	}

	// Oversized worker count.
	det := parallel.NewStateDBDeterministicBlockSTMBlockState(statedb, block.txHashes(txs), 2)
	rt = block.newRuntime(t, det, statedb, nil)
	if _, err := newDeterministicBlockSTMExecutor(Config{Workers: 70_000}, rt); err == nil {
		t.Fatalf("oversized worker count must be rejected")
	}

	// Nil TxnState factory.
	rt = block.newRuntime(t, det, statedb, nil)
	rt.TxnStateFactory = nil
	if _, err := newDeterministicBlockSTMExecutor(Config{Workers: 2}, rt); err == nil {
		t.Fatalf("nil TxnState factory must be rejected")
	}
}

// Gate helpers: least-gas tie-break toward the lower worker ID, done-worker
// exclusion, and the fast-forward/done quiescence predicate.
func TestDetBlockSTMExecutorGateHelpers(t *testing.T) {
	block := detRMWBlock(2)
	exec, _ := buildDetBlockSTM(t, block, 3, nil)

	bump := func(worker int, delta uint64) {
		evm, err := exec.core.acquireWorkerEVM(worker)
		if err != nil {
			t.Fatalf("evm: %v", err)
		}
		bumpTopLevelGasConsumed(evm, delta)
	}
	clock := func(worker int) uint64 {
		g, err := exec.core.workerGasConsumed(worker)
		if err != nil {
			t.Fatalf("clock: %v", err)
		}
		return g
	}

	idle := make([]atomic.Bool, 3)
	done := make([]atomic.Bool, 3)

	// Clocks: w0=10, w1=10, w2=50.
	bump(0, 10)
	bump(1, 10)
	bump(2, 50)

	least := func(worker int) bool {
		ok, err := exec.isLeastGasWorker(worker, clock(worker), done)
		if err != nil {
			t.Fatalf("least: %v", err)
		}
		return ok
	}
	if !least(0) {
		t.Fatalf("w0 must win the equal-gas tie")
	}
	if least(1) {
		t.Fatalf("w1 must lose the tie to w0")
	}
	// Excluding w0 as done hands the tie to w1.
	done[0].Store(true)
	if !least(1) {
		t.Fatalf("done workers must be excluded from the gate")
	}
	done[0].Store(false)

	// Quiescence predicate: w2 (clock 50, busy) blocks a jump bounded at 50
	// but not at 49; idle workers never block.
	idle[1].Store(true)
	idle[2].Store(false)
	ok, err := exec.othersPastOrIdle(0, 50, idle, done)
	if err != nil {
		t.Fatalf("barrier: %v", err)
	}
	if ok {
		t.Fatalf("busy worker at exactly the bound must block the quiescence predicate")
	}
	ok, err = exec.othersPastOrIdle(0, 49, idle, done)
	if err != nil {
		t.Fatalf("barrier: %v", err)
	}
	if !ok {
		t.Fatalf("busy worker strictly past the bound must not block")
	}
	idle[2].Store(true)
	ok, err = exec.othersPastOrIdle(0, 100, idle, done)
	if err != nil || !ok {
		t.Fatalf("idle workers must never block the quiescence predicate (ok=%v err=%v)", ok, err)
	}
}

// The didNotWriteNewKeys point rewind must revalidate only the publishing
// transaction, while a sweep rewind revalidates its successors too.
func TestDetSchedulerPointVsSweepPublishRewind(t *testing.T) {
	countTx1Validations := func(dnwk bool) int {
		s := newDetBlockSTMScheduler(2)
		afford := func(int) bool { return true }
		validations := 0
		s.onValidateClaim = func(tx int, _ uint32, _ uint64) {
			if tx == 1 {
				validations++
			}
		}
		// Issue and publish both txs; validate both once.
		if c := s.claim(0, afford); c.txIndex != 0 {
			t.Fatalf("claim: %+v", c)
		}
		s.finishExecutionPublish(0, 0, 50, false)
		if c := s.claim(10, afford); c.txIndex != 1 {
			t.Fatalf("claim: %+v", c)
		}
		s.finishExecutionPublish(1, 0, 60, false)
		if c := s.claim(100, afford); c.kind != detClaimValidate || c.txIndex != 0 {
			t.Fatalf("claim: %+v", c)
		}
		if c := s.claim(100, afford); c.kind != detClaimValidate || c.txIndex != 1 {
			t.Fatalf("claim: %+v", c)
		}
		// Abort tx0 at cutoff 101 and republish at 150 with/without new keys.
		if !s.tryAbort(0, 0, 101, func() {}) {
			t.Fatalf("abort failed")
		}
		s.abortRewinds(0, 101)
		// The abort sweep revalidates tx1 first (validation preference),
		// then the re-execution of tx0 is claimed.
		if c := s.claim(120, afford); c.kind != detClaimValidate || c.txIndex != 1 {
			t.Fatalf("abort-sweep revalidation claim: %+v", c)
		}
		if c := s.claim(121, afford); c.kind != detClaimExecute || c.txIndex != 0 {
			t.Fatalf("re-exec claim: %+v", c)
		}
		s.finishExecutionPublish(0, 1, 150, dnwk)
		// Drain all remaining claims; count tx1 validations.
		for i := 0; i < 10; i++ {
			c := s.claim(uint64(200+i), afford)
			if c.kind == detClaimNone {
				break
			}
		}
		return validations
	}
	withPoint := countTx1Validations(true)
	withSweep := countTx1Validations(false)
	if withSweep != withPoint+1 {
		t.Fatalf("sweep republish must revalidate tx1 exactly once more than the point republish: point=%d sweep=%d", withPoint, withSweep)
	}
}

// Fast-forward determinism and liveness: with aborts near end-of-block the
// jump fires, and its event stream is identical across delayed runs (the
// freeze-then-reconfirm re-read makes the target schedule-pure).
func TestDetBlockSTMExecutorFastForwardDeterminism(t *testing.T) {
	capture := func(delay time.Duration) []string {
		block := detRMWBlock(10)
		rec := newDetExecRecorder()
		if delay > 0 {
			rec.execHook = func(ctx context.Context, txIndex int) error {
				time.Sleep(delay)
				return nil
			}
		}
		exec, _ := buildDetBlockSTM(t, block, 4, rec)
		trace := &detScheduleTrace{}
		trace.install(exec)
		if _, err := exec.Run(context.Background()); err != nil {
			t.Fatalf("run: %v", err)
		}
		trace.mu.Lock()
		defer trace.mu.Unlock()
		out := append([]string(nil), trace.fastForwards...)
		sort.Strings(out)
		return out
	}
	base := capture(0)
	for run := 1; run <= 3; run++ {
		got := capture(time.Duration(run) * time.Millisecond)
		if fmt.Sprint(got) != fmt.Sprint(base) {
			t.Fatalf("run %d fast-forward events diverged:\nbase: %v\ngot:  %v", run, base, got)
		}
	}
}
