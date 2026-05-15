package blockexecutor

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/core/types"
)

// ---------- Parsing tests ----------

func TestPrebuiltScheduleRejectsNilSchedule(t *testing.T) {
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(1, newRuntimeRecorder(nil)), nil)
	var se *ScheduleInvalidError
	if !errors.As(err, &se) || se.Stage != "parse" {
		t.Fatalf("expected parse-stage ScheduleInvalidError, got %v", err)
	}
}

func TestPrebuiltScheduleRejectsWrongPlacementCount(t *testing.T) {
	sched := &Schedule{Placements: []TaskPlacement{
		{Kind: TaskKindExecute, TxIndex: 0, Gas: 0, WorkerID: 0},
	}}
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(1, newRuntimeRecorder(nil)), sched)
	requireParseError(t, err, "schedule has 1 placements, expected 2")
}

func TestPrebuiltScheduleRejectsDuplicatePlacement(t *testing.T) {
	sched := &Schedule{Placements: []TaskPlacement{
		{Kind: TaskKindExecute, TxIndex: 0, Gas: 0, WorkerID: 0},
		{Kind: TaskKindExecute, TxIndex: 0, Gas: 100, WorkerID: 0},
	}}
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(1, newRuntimeRecorder(nil)), sched)
	requireParseError(t, err, "duplicate Execute placement for tx 0")
}

func TestPrebuiltScheduleRejectsDuplicateValidate(t *testing.T) {
	sched := &Schedule{Placements: []TaskPlacement{
		{Kind: TaskKindExecute, TxIndex: 0, Gas: 0, WorkerID: 0},
		{Kind: TaskKindExecute, TxIndex: 1, Gas: 100, WorkerID: 0},
		{Kind: TaskKindValidate, TxIndex: 0, Gas: 22001, WorkerID: 0},
		{Kind: TaskKindValidate, TxIndex: 0, Gas: 50000, WorkerID: 0},
	}}
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(2, newRuntimeRecorder(nil)), sched)
	requireParseError(t, err, "duplicate Validate placement for tx 0")
}


func TestPrebuiltScheduleRejectsOutOfRangeTxIndex(t *testing.T) {
	sched := &Schedule{Placements: []TaskPlacement{
		{Kind: TaskKindExecute, TxIndex: 0, Gas: 0, WorkerID: 0},
		{Kind: TaskKindValidate, TxIndex: 5, Gas: 22001, WorkerID: 0},
	}}
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(1, newRuntimeRecorder(nil)), sched)
	requireParseError(t, err, "tx index 5 out of range")
}

func TestPrebuiltScheduleRejectsUnknownTaskKind(t *testing.T) {
	sched := &Schedule{Placements: []TaskPlacement{
		{Kind: TaskKind(99), TxIndex: 0, Gas: 0, WorkerID: 0},
		{Kind: TaskKindValidate, TxIndex: 0, Gas: 22001, WorkerID: 0},
	}}
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(1, newRuntimeRecorder(nil)), sched)
	requireParseError(t, err, "unknown task kind 99")
}

func TestPrebuiltScheduleRejectsOutOfRangeWorker(t *testing.T) {
	sched := &Schedule{Placements: []TaskPlacement{
		{Kind: TaskKindExecute, TxIndex: 0, Gas: 0, WorkerID: 2},
		{Kind: TaskKindValidate, TxIndex: 0, Gas: 22001, WorkerID: 0},
	}}
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(1, newRuntimeRecorder(nil)), sched)
	requireParseError(t, err, "worker ID 2 out of range")
}

func TestPrebuiltScheduleRejectsSameGasCollisionOnWorker(t *testing.T) {
	sched := &Schedule{Placements: []TaskPlacement{
		{Kind: TaskKindExecute, TxIndex: 0, Gas: 0, WorkerID: 0},
		{Kind: TaskKindExecute, TxIndex: 1, Gas: 100, WorkerID: 0},
		{Kind: TaskKindValidate, TxIndex: 0, Gas: 100, WorkerID: 0},
		{Kind: TaskKindValidate, TxIndex: 1, Gas: 50000, WorkerID: 0},
	}}
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(2, newRuntimeRecorder(nil)), sched)
	requireParseError(t, err, "two placements at the same start gas 100")
}

func TestPrebuiltScheduleRejectsValidateStartNotAboveExecuteStart(t *testing.T) {
	sched := &Schedule{Placements: []TaskPlacement{
		{Kind: TaskKindExecute, TxIndex: 0, Gas: 100, WorkerID: 0},
		{Kind: TaskKindValidate, TxIndex: 0, Gas: 100, WorkerID: 0},
	}}
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(1, newRuntimeRecorder(nil)), sched)
	requireParseError(t, err, "Execute predecessor")
}

func TestPrebuiltScheduleRejectsValidateStartNotAbovePriorValidate(t *testing.T) {
	// V(1) at (500, worker=0) packs to a lower position than V(0) at
	// (500, worker=1), so V(1) is not strictly greater than its V(0)
	// predecessor under the packed total order.
	sched := &Schedule{Placements: []TaskPlacement{
		{Kind: TaskKindExecute, TxIndex: 0, Gas: 0, WorkerID: 0},
		{Kind: TaskKindExecute, TxIndex: 1, Gas: 200, WorkerID: 0},
		{Kind: TaskKindValidate, TxIndex: 0, Gas: 500, WorkerID: 1},
		{Kind: TaskKindValidate, TxIndex: 1, Gas: 500, WorkerID: 0},
	}}
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 2}, newTestRuntime(2, newRuntimeRecorder(nil)), sched)
	requireParseError(t, err, "Validate(tx=0) predecessor")
}

func TestPrebuiltScheduleRejectsStartGasAboveBlockLimit(t *testing.T) {
	runtimeCfg := newTestRuntime(1, newRuntimeRecorder(nil))
	runtimeCfg.BlockGasLimit = 10_000
	sched := &Schedule{Placements: []TaskPlacement{
		{Kind: TaskKindExecute, TxIndex: 0, Gas: 10_000, WorkerID: 0}, // == limit
		{Kind: TaskKindValidate, TxIndex: 0, Gas: 10_001, WorkerID: 0},
	}}
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, runtimeCfg, sched)
	requireParseError(t, err, "not below per-worker gas limit")
}

func TestPrebuiltScheduleRejectsEndGasAboveBlockLimit(t *testing.T) {
	runtimeCfg := newTestRuntime(1, newRuntimeRecorder(nil))
	runtimeCfg.BlockGasLimit = 30_000
	// tx[0].Gas() == 21_000, so start 9_001 + 21_000 = 30_001 >= 30_000 limit
	sched := &Schedule{Placements: []TaskPlacement{
		{Kind: TaskKindExecute, TxIndex: 0, Gas: 9_001, WorkerID: 0},
		{Kind: TaskKindValidate, TxIndex: 0, Gas: 25_000, WorkerID: 0},
	}}
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, runtimeCfg, sched)
	requireParseError(t, err, "not below per-worker gas limit")
}

// ---------- Rule 1 tests ----------

func TestPrebuiltScheduleRule1NoAdvance(t *testing.T) {
	// E(0) end gas = 22000 (TxGas + 1000). V(0) at 22001 forces 1-gas advance.
	// E(1) start at 22002 matches V(0) commitCompletionPos (no advance).
	recorder := newRuntimeRecorder(nil)
	sched := singleWorkerStandardSchedule(2)
	r := newTestRuntime(2, recorder)
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, r, sched)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	res, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(res.Receipts) != 2 {
		t.Fatalf("expected 2 receipts, got %d", len(res.Receipts))
	}
	for i, r := range res.Receipts {
		if r == nil {
			t.Fatalf("receipt %d nil", i)
		}
	}
}

func TestPrebuiltScheduleRule1AdvanceForwardChangesVersions(t *testing.T) {
	recorder := newRuntimeRecorder(nil)
	// Force V(0) to start at gas 30_000 (well past E(0) finish at 22_000) so
	// validation snapshot/commit reflect the higher gas.
	sched := &Schedule{Placements: []TaskPlacement{
		{Kind: TaskKindExecute, TxIndex: 0, Gas: 0, WorkerID: 0},
		{Kind: TaskKindValidate, TxIndex: 0, Gas: 30_000, WorkerID: 0},
	}}
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(1, recorder), sched)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	commit := recorder.commitVersions[0]
	if len(commit) != 1 {
		t.Fatalf("unexpected commit versions: %v", commit)
	}
	if got := versionGas(commit[0]); got != 30_000 {
		t.Fatalf("commit gas = %d, want 30_000 (advance to V(0).Gas)", got)
	}
}

func TestPrebuiltScheduleRule1BackwardsStepReturnsError(t *testing.T) {
	// V(0) at 21_500 < E(0) finish gas 22_000 → Rule 1 backwards step.
	sched := &Schedule{Placements: []TaskPlacement{
		{Kind: TaskKindExecute, TxIndex: 0, Gas: 0, WorkerID: 0},
		{Kind: TaskKindValidate, TxIndex: 0, Gas: 21_500, WorkerID: 0},
	}}
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(1, newRuntimeRecorder(nil)), sched)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	_, runErr := ex.Run(context.Background())
	var se *ScheduleInvalidError
	if !errors.As(runErr, &se) || se.Stage != "runtime" {
		t.Fatalf("expected runtime ScheduleInvalidError, got %v", runErr)
	}
	if se.ActualGas != 22_000 || se.RequestedGas != 21_500 {
		t.Fatalf("error did not carry expected actual/requested gas: %+v", se)
	}
}

// ---------- Rule 2 tests ----------

// TestPrebuiltScheduleIsLeastGasWorkerBreaksTiesByWorkerID is a direct unit
// test of the Rule 2 tie-break helper. The integration tie-break is implicit
// (see the executor's worker loop), but it is racy to assert because the
// pre-charge inside executeTx widens the gas gap before the loser's poll lands.
func TestPrebuiltScheduleIsLeastGasWorkerBreaksTiesByWorkerID(t *testing.T) {
	r := newTestRuntime(1, newRuntimeRecorder(nil))
	core, err := newPerWorkerTestExecutorCore(r, 2)
	if err != nil {
		t.Fatalf("core: %v", err)
	}
	ex := &PrebuiltScheduleExecutor{
		core:       core,
		txMeta:     make([]slotMeta, 1),
		txExecData: make([]slotData, 1),
	}
	workerDone := make([]atomic.Bool, 2)

	bumpTopLevelGasConsumed(core.evmByWorker[0], 200)
	bumpTopLevelGasConsumed(core.evmByWorker[1], 200)

	ok0, err := ex.isLeastGasWorker(0, 200, workerDone)
	if err != nil {
		t.Fatalf("isLeastGasWorker 0: %v", err)
	}
	if !ok0 {
		t.Fatal("expected worker 0 to win equal-gas tie")
	}

	ok1, err := ex.isLeastGasWorker(1, 200, workerDone)
	if err != nil {
		t.Fatalf("isLeastGasWorker 1: %v", err)
	}
	if ok1 {
		t.Fatal("expected worker 1 to lose equal-gas tie to lower worker ID")
	}

	// Mark worker 0 done; worker 1 then wins by default.
	workerDone[0].Store(true)
	ok1Again, err := ex.isLeastGasWorker(1, 200, workerDone)
	if err != nil {
		t.Fatalf("isLeastGasWorker 1 after worker 0 done: %v", err)
	}
	if !ok1Again {
		t.Fatal("expected worker 1 to win once worker 0 is marked done")
	}
}

// TestPrebuiltScheduleMultiWorkerSmoke runs a 2-worker schedule end-to-end
// and asserts the schedule's worker assignment is honored.
func TestPrebuiltScheduleMultiWorkerSmoke(t *testing.T) {
	recorder := newRuntimeRecorder(nil)
	sched := &Schedule{Placements: []TaskPlacement{
		{Kind: TaskKindExecute, TxIndex: 0, Gas: 0, WorkerID: 0},
		{Kind: TaskKindExecute, TxIndex: 1, Gas: 0, WorkerID: 1},
		{Kind: TaskKindValidate, TxIndex: 0, Gas: 22_001, WorkerID: 0},
		{Kind: TaskKindValidate, TxIndex: 1, Gas: 23_001, WorkerID: 1},
	}}
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 2}, newTestRuntime(2, recorder), sched)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	if got := recorder.execWorkers[0]; len(got) != 1 || got[0] != 0 {
		t.Fatalf("E(0) on wrong worker: %v", got)
	}
	if got := recorder.execWorkers[1]; len(got) != 1 || got[0] != 1 {
		t.Fatalf("E(1) on wrong worker: %v", got)
	}
}

// ---------- Rule 3 tests ----------

func TestPrebuiltScheduleRule3RuntimePredecessorFinishedLate(t *testing.T) {
	// V(0) on worker 1 at gas 100. E(0) is on worker 0 and finishes at gas
	// 22_000. Position(22_000, 0) >> position(100, 1), so V(0) sees its
	// predecessor finished too late at runtime.
	sched := &Schedule{Placements: []TaskPlacement{
		{Kind: TaskKindExecute, TxIndex: 0, Gas: 0, WorkerID: 0},
		{Kind: TaskKindValidate, TxIndex: 0, Gas: 100, WorkerID: 1},
	}}
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 2}, newTestRuntime(1, newRuntimeRecorder(nil)), sched)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	_, runErr := ex.Run(context.Background())
	var se *ScheduleInvalidError
	if !errors.As(runErr, &se) || se.Stage != "runtime" {
		t.Fatalf("expected runtime ScheduleInvalidError, got %v", runErr)
	}
	if !strings.Contains(se.Reason, "Execute(tx=0)") {
		t.Fatalf("error reason did not mention Execute predecessor: %v", se.Reason)
	}
}

func TestPrebuiltScheduleRule3RuntimePriorValidateLate(t *testing.T) {
	// 2 txs. V(1) is placed such that the start-gas precondition holds but
	// V(0)'s actual commit position lands at or beyond V(1)'s position.
	// E(0) on worker 0 finishes at 22_000.
	// V(0) on worker 0 at 22_001 → commitCompletionPos = position(22_002, 0).
	// E(1) on worker 0 at 22_002 → finishes at 22_002 + 21_000 + 2_000 = 45_002
	//   on packed position (45_002, 0).
	// V(1) on worker 1 at 22_500: position (22_500, 1).
	//   Start-gas precondition vs V(0) at (22_001, 0): (22_500,1) > (22_001,0) ✓
	//   Start-gas precondition vs E(1) at (22_002, 0): (22_500,1) > (22_002,0) ✓
	// Runtime: needs V(0).commitCompletionPos = (22_002, 0) < (22_500, 1) ✓ for V(0)
	//          needs E(1).execCompletionPos = (45_002, 0) < (22_500, 1) — FAILS
	// So V(1) errors out at runtime naming E(1).
	sched := &Schedule{Placements: []TaskPlacement{
		{Kind: TaskKindExecute, TxIndex: 0, Gas: 0, WorkerID: 0},
		{Kind: TaskKindExecute, TxIndex: 1, Gas: 22_002, WorkerID: 0},
		{Kind: TaskKindValidate, TxIndex: 0, Gas: 22_001, WorkerID: 0},
		{Kind: TaskKindValidate, TxIndex: 1, Gas: 22_500, WorkerID: 1},
	}}
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 2}, newTestRuntime(2, newRuntimeRecorder(nil)), sched)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	_, runErr := ex.Run(context.Background())
	var se *ScheduleInvalidError
	if !errors.As(runErr, &se) || se.Stage != "runtime" {
		t.Fatalf("expected runtime ScheduleInvalidError, got %v", runErr)
	}
}

func TestPrebuiltScheduleRule3HappyPath(t *testing.T) {
	recorder := newRuntimeRecorder(nil)
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(3, recorder), singleWorkerStandardSchedule(3))
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	res, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(res.Receipts) != 3 {
		t.Fatalf("expected 3 receipts, got %d", len(res.Receipts))
	}
}

// ---------- Equivalence and re-execution tests ----------

func TestPrebuiltScheduleEquivalenceReceipts(t *testing.T) {
	recAlgo := newRuntimeRecorder(nil)
	algo, err := newDeterministicExecutor(Config{Workers: 1}, newTestRuntime(3, recAlgo))
	if err != nil {
		t.Fatalf("algo new: %v", err)
	}
	resAlgo, err := algo.Run(context.Background())
	if err != nil {
		t.Fatalf("algo run: %v", err)
	}

	recPb := newRuntimeRecorder(nil)
	pb, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(3, recPb), singleWorkerStandardSchedule(3))
	if err != nil {
		t.Fatalf("prebuilt new: %v", err)
	}
	resPb, err := pb.Run(context.Background())
	if err != nil {
		t.Fatalf("prebuilt run: %v", err)
	}

	if len(resAlgo.Receipts) != len(resPb.Receipts) {
		t.Fatalf("receipt counts differ: algo=%d prebuilt=%d", len(resAlgo.Receipts), len(resPb.Receipts))
	}
	for i := range resAlgo.Receipts {
		if resAlgo.Receipts[i].GasUsed != resPb.Receipts[i].GasUsed {
			t.Fatalf("receipt %d gas used differs: algo=%d prebuilt=%d", i, resAlgo.Receipts[i].GasUsed, resPb.Receipts[i].GasUsed)
		}
	}
}

func TestPrebuiltScheduleHandlesReexecution(t *testing.T) {
	// Force V(0) to fail once → triggers re-execution path. Use a single-tx
	// schedule so the unpredicted reexec gas does not collide with a follow-on
	// E(1) Rule 1 boundary (see "Schedule for re-execution" open question in
	// the design doc).
	recorder := newRuntimeRecorder(map[int]bool{0: true})
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(1, recorder), singleWorkerStandardSchedule(1))
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	if recorder.execCalls[0] != 2 {
		t.Fatalf("expected tx 0 executed twice (initial + re-exec), got %d", recorder.execCalls[0])
	}
}

// ---------- Failure cleanup ----------

func TestPrebuiltScheduleNoWriteBackOnError(t *testing.T) {
	var writeBackCalled atomic.Bool
	runtimeCfg := newTestRuntime(1, newRuntimeRecorder(nil))
	runtimeCfg.WriteBack = func() error {
		writeBackCalled.Store(true)
		return nil
	}
	// Construct a backwards-step schedule to force a runtime error.
	sched := &Schedule{Placements: []TaskPlacement{
		{Kind: TaskKindExecute, TxIndex: 0, Gas: 0, WorkerID: 0},
		{Kind: TaskKindValidate, TxIndex: 0, Gas: 21_500, WorkerID: 0},
	}}
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, runtimeCfg, sched)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	if _, err := ex.Run(context.Background()); err == nil {
		t.Fatal("expected run error")
	}
	if writeBackCalled.Load() {
		t.Fatal("WriteBack should not be called on schedule error")
	}
}

// ---------- Schedule input / factory ----------

func TestSetCurrentScheduleHandoff(t *testing.T) {
	sched := singleWorkerStandardSchedule(1)
	if prev := SetCurrentSchedule(sched); prev != nil {
		t.Fatalf("expected previous schedule to be nil, got %v", prev)
	}
	got, err := takeCurrentSchedule()
	if err != nil {
		t.Fatalf("take: %v", err)
	}
	if got != sched {
		t.Fatalf("got %p want %p", got, sched)
	}
	// Second take fails.
	if _, err := takeCurrentSchedule(); err == nil {
		t.Fatal("expected second take to fail")
	}
}

func TestFactoryByTypeRegistersPrebuilt(t *testing.T) {
	if FactoryByType(ExecutorTypeDeterministicMVCCPrebuilt) == nil {
		t.Fatal("factory not registered")
	}
}

// ---------- Liveness ----------

func TestPrebuiltScheduleLivenessManySameWorkerWaits(t *testing.T) {
	// Build a 4-tx schedule on a single worker; this stresses sequential waits
	// without any deadlock concern.
	sched := singleWorkerStandardSchedule(4)
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(4, newRuntimeRecorder(nil)), sched)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := ex.Run(context.Background())
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("executor did not finish within 2s — possible liveness regression")
	}
}

// ---------- Helpers ----------

// singleWorkerStandardSchedule returns the canonical 1-worker schedule for
// n txs under the default test runtime (TxGas 21_000, exec bump 1000*(i+1),
// commit estimate 0, commit progress bump 1).
//
// Per-tx gas accounting on a single worker (worker 0):
//   E(i) start at curGas; charge 21_000 (TxGas pre-charge) + 1000*(i+1) →
//     end at curGas + 21_000 + 1000*(i+1).
//   V(i) start at E(i)_end + 1 (Rule 1 advance by 1 to satisfy strict less);
//     commit publishes commitCompletionPos at V(i)_start + 1 (progress bump).
//   So E(i+1) start at V(i)_start + 1 (no advance).
func singleWorkerStandardSchedule(n int) *Schedule {
	placements := make([]TaskPlacement, 0, 2*n)
	curGas := uint64(0)
	for i := 0; i < n; i++ {
		execStart := curGas
		execEnd := execStart + 21_000 + uint64(1000*(i+1))
		validateStart := execEnd + 1
		commitEnd := validateStart + 1
		placements = append(placements,
			TaskPlacement{Kind: TaskKindExecute, TxIndex: i, Gas: execStart, WorkerID: 0},
			TaskPlacement{Kind: TaskKindValidate, TxIndex: i, Gas: validateStart, WorkerID: 0},
		)
		curGas = commitEnd
	}
	return &Schedule{Placements: placements}
}

func requireParseError(t *testing.T, err error, substr string) {
	t.Helper()
	var se *ScheduleInvalidError
	if !errors.As(err, &se) {
		t.Fatalf("expected ScheduleInvalidError, got %v", err)
	}
	if se.Stage != "parse" {
		t.Fatalf("expected parse-stage error, got %q", se.Stage)
	}
	if !strings.Contains(se.Reason, substr) {
		t.Fatalf("expected reason to contain %q, got %q", substr, se.Reason)
	}
}

// Sanity hook to silence the unused-import linter if not all imports get used
// in some build configuration.
var _ = parallel.ObjectVersion(0)
var _ = sync.Mutex{}
var _ = types.NewTx
