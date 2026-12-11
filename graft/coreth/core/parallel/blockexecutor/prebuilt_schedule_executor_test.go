package blockexecutor

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
)

// ptPre is how far executeTx advances a worker's clock before it runs a
// transaction: the execution pre-charge, which is
// parallel.IntrinsicBaseClockGas because the prebuilt executor's worker EVMs
// split gas cost. The default test runtime's execution of tx i then advances
// the clock by 1000*(i+1), so E(i) ends ptPre + 1000*(i+1) above its start.
const ptPre = parallel.IntrinsicBaseClockGas

// ---------- Parsing tests ----------
//
// The Schedule shape (one TxPlacement per tx, each with an Execute and a
// Validate TaskSlot) eliminates duplicate/missing/out-of-range-TxIndex/
// unknown-Kind/wrong-count-of-2N cases by construction. What remains at
// parse time:
//   - schedule.Txs length mismatch vs runtime.Txs
//   - per-slot WorkerID range (required for queue indexing)
//   - Rule 3 start-gas precondition on packed positions

func TestPrebuiltScheduleRejectsNilSchedule(t *testing.T) {
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(1, newRuntimeRecorder(nil)), nil)
	var se *ScheduleInvalidError
	if !errors.As(err, &se) || se.Stage != "parse" {
		t.Fatalf("expected parse-stage ScheduleInvalidError, got %v", err)
	}
}

func TestPrebuiltScheduleRejectsWrongTxCount(t *testing.T) {
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: ptPre + 1_000, WorkerID: 0}},
	}}
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(2, newRuntimeRecorder(nil)), sched)
	requireParseError(t, err, "schedule has 1 tx placements, expected 2")
}

func TestPrebuiltScheduleRejectsOutOfRangeWorker(t *testing.T) {
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 2}, Validate: TaskSlot{Gas: ptPre + 1_000, WorkerID: 0}},
	}}
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(1, newRuntimeRecorder(nil)), sched)
	requireParseError(t, err, "worker ID 2 out of range")
}

func TestPrebuiltScheduleRejectsValidateStartNotAboveExecuteStart(t *testing.T) {
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 100, WorkerID: 0}, Validate: TaskSlot{Gas: 100, WorkerID: 0}},
	}}
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(1, newRuntimeRecorder(nil)), sched)
	requireParseError(t, err, "Execute predecessor")
}

func TestPrebuiltScheduleRejectsValidateStartNotAbovePriorValidate(t *testing.T) {
	// V(1) at (500, worker=0) packs to a lower position than V(0) at
	// (500, worker=1), so V(1) is not strictly greater than its V(0)
	// predecessor under the packed total order.
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: 500, WorkerID: 1}},
		{Execute: TaskSlot{Gas: 200, WorkerID: 0}, Validate: TaskSlot{Gas: 500, WorkerID: 0}},
	}}
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 2}, newTestRuntime(2, newRuntimeRecorder(nil)), sched)
	requireParseError(t, err, "Validate(tx=0) predecessor")
}

// ---------- Rule 1 tests ----------
//
// Rule 1 contract: scheduled task.Gas must equal the worker's live gas (no-op
// advance), or be strictly above it (fast-forward), or the run aborts.

func TestPrebuiltScheduleRule1AtScheduledGas(t *testing.T) {
	// Standard schedule lines up scheduled gas with the worker's natural live
	// gas progression at every task boundary; no advances, no errors.
	recorder := newRuntimeRecorder(nil)
	sched := singleWorkerStandardSchedule(2)
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(2, recorder), sched)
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

// TestPrebuiltScheduleRule1ForwardFastForwards: V(0) is scheduled at gas
// 30_000 (above E(0)'s natural end at ptPre + 1_000). Rule 1 fast-forwards the
// worker's gas, and downstream version sampling reflects the post-advance gas.
func TestPrebuiltScheduleRule1ForwardFastForwards(t *testing.T) {
	recorder := newRuntimeRecorder(nil)
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: 30_000, WorkerID: 0}},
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
		t.Fatalf("commit gas = %d, want 30_000 (fast-forwarded to V(0).Gas)", got)
	}
}

// TestPrebuiltScheduleRule1BackwardsReturnsError: V(0) is scheduled at gas
// ptPre + 500, but E(0) finishes at gas ptPre + 1_000. The worker has already passed the
// scheduled start; the schedule can't be honored.
func TestPrebuiltScheduleRule1BackwardsReturnsError(t *testing.T) {
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: ptPre + 500, WorkerID: 0}},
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
	if !strings.Contains(se.Reason, "lower gas") {
		t.Fatalf("error reason did not mention lower gas: %v", se.Reason)
	}
}

// ---------- Rule 2 tests ----------

// Direct unit test of the Rule 2 tie-break helper. Integration-level tests of
// the wait are racy because the pre-charge inside executeTx widens the gas
// gap before the loser polls.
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

	workerDone[0].Store(true)
	ok1Again, err := ex.isLeastGasWorker(1, 200, workerDone)
	if err != nil {
		t.Fatalf("isLeastGasWorker 1 after worker 0 done: %v", err)
	}
	if !ok1Again {
		t.Fatal("expected worker 1 to win once worker 0 is marked done")
	}
}

func TestPrebuiltScheduleMultiWorkerSmoke(t *testing.T) {
	recorder := newRuntimeRecorder(nil)
	// Each worker's tasks line up with its own natural progression. Worker 0
	// runs tx 0: E at 0, V at ptPre + 1_000. Worker 1 runs tx 1: E at 0
	// (worker 1's natural start), V at ptPre + 2_000 (E(1)'s end gas, since tx
	// 1's exec bump is 2000).
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: ptPre + 1_000, WorkerID: 0}},
		{Execute: TaskSlot{Gas: 0, WorkerID: 1}, Validate: TaskSlot{Gas: ptPre + 2_000, WorkerID: 1}},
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

func TestPrebuiltScheduleRecordsWorkerRunAndSpinWaitMetrics(t *testing.T) {
	recorder := newRuntimeRecorder(nil)
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: ptPre + 1_000, WorkerID: 0}},
		{Execute: TaskSlot{Gas: 0, WorkerID: 1}, Validate: TaskSlot{Gas: ptPre + 2_000, WorkerID: 1}},
	}}
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 2}, newTestRuntime(2, recorder), sched)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	res, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if res.TotalWorkerRunTime <= 0 {
		t.Fatalf("expected positive total worker run time, got %v", res.TotalWorkerRunTime)
	}
	if res.TotalSpinWaitTime < 0 {
		t.Fatalf("spin-wait time must be non-negative, got %v", res.TotalSpinWaitTime)
	}
	// Spin-waiting happens inside the Rule 2 / Rule 3 wait loops, which run
	// within each worker's lifetime, so it can never exceed total run time.
	if res.TotalSpinWaitTime > res.TotalWorkerRunTime {
		t.Fatalf("spin-wait %v exceeds total worker run time %v", res.TotalSpinWaitTime, res.TotalWorkerRunTime)
	}
}

// ---------- Rule 3 tests ----------

func TestPrebuiltScheduleRule3RuntimePredecessorFinishedLate(t *testing.T) {
	// V(0) on worker 1 at gas 0 — worker 1 starts at gas 0, runs V(0)
	// immediately at live gas 0 (myPos = position(0, 1)). E(0) on worker 0
	// finishes at packed position (ptPre + 1_000, 0), far above myPos. Rule 3
	// runtime check fires for E(0).
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: 0, WorkerID: 1}},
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
	// Schedule V(1) on worker 0 at gas ptPre + 1_001 (worker 0's natural gas
	// after V(0)'s commit). E(1) on worker 1 finishes at packed position
	// (ptPre + 2_000, 1), which is above V(1)'s myPos (ptPre + 1_001, 0). Rule
	// 3 fires for E(1).
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: ptPre + 1_000, WorkerID: 0}},
		{Execute: TaskSlot{Gas: 0, WorkerID: 1}, Validate: TaskSlot{Gas: ptPre + 1_001, WorkerID: 0}},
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

// ---------- Validation gas tests ----------

// TestPrebuiltScheduleValidationGasAdvancesClock: with ValidationGas set, each
// validate task charges all but the last gas of it as it starts, so it
// validates and commits at its start plus ValidationGas - 1, and commitTx's
// last gas leaves the worker at its start plus ValidationGas, where the
// schedule places the worker's next task.
func TestPrebuiltScheduleValidationGasAdvancesClock(t *testing.T) {
	recorder := newRuntimeRecorder(nil)
	sched := singleWorkerScheduleWithValidationGas(3, ValidationClockGas)
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(3, recorder), sched)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	for i, p := range sched.Txs {
		want := p.Validate.Gas + ValidationClockGas - 1
		for _, got := range []struct {
			name     string
			versions []parallel.ObjectVersion
		}{
			{"validation", recorder.validationSnapshots[i]},
			{"commit", recorder.commitVersions[i]},
		} {
			if len(got.versions) != 1 || versionGas(got.versions[0]) != want {
				gas := make([]uint64, len(got.versions))
				for j, v := range got.versions {
					gas[j] = versionGas(v)
				}
				t.Fatalf("tx %d %s at gas %v, want once at %d (V(%d).Gas %d + %d - 1)", i, got.name, gas, want, i, p.Validate.Gas, ValidationClockGas)
			}
		}
	}
}

// TestPrebuiltScheduleValidationGasRejectsTaskInsideValidation: a schedule
// that places the next task on a validate task's worker before the validate
// task's start plus ValidationGas cannot be honored: the worker is past it.
func TestPrebuiltScheduleValidationGasRejectsTaskInsideValidation(t *testing.T) {
	sched := singleWorkerScheduleWithValidationGas(2, ValidationClockGas)
	sched.Txs[1].Execute.Gas--
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(2, newRuntimeRecorder(nil)), sched)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	_, runErr := ex.Run(context.Background())
	var se *ScheduleInvalidError
	if !errors.As(runErr, &se) || se.Stage != "runtime" {
		t.Fatalf("expected runtime ScheduleInvalidError, got %v", runErr)
	}
	if !strings.Contains(se.Reason, "lower gas") {
		t.Fatalf("error reason did not mention lower gas: %v", se.Reason)
	}
}

// TestPrebuiltScheduleValidationGasPublishesWritesAtItsEnd: V(0)'s writes are
// visible to tasks that start at V(0).Gas + ValidationGas, on any worker, and
// not to those that start one gas earlier.
func TestPrebuiltScheduleValidationGasPublishesWritesAtItsEnd(t *testing.T) {
	validate0 := ptPre + 1_000
	for _, tc := range []struct {
		name    string
		exec1   uint64
		visible bool
	}{
		{"at the end", validate0 + ValidationClockGas, true},
		{"one gas earlier", validate0 + ValidationClockGas - 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := newRuntimeRecorder(nil)
			sched := &Schedule{
				Txs: []TxPlacement{
					{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: validate0, WorkerID: 0}},
					{Execute: TaskSlot{Gas: tc.exec1, WorkerID: 1}, Validate: TaskSlot{Gas: tc.exec1 + ptPre + 2_000, WorkerID: 1}},
				},
				ValidationGas: ValidationClockGas,
			}
			ex, err := newPrebuiltScheduleExecutor(Config{Workers: 2}, newTestRuntime(2, recorder), sched)
			if err != nil {
				t.Fatalf("new executor: %v", err)
			}
			if _, err := ex.Run(context.Background()); err != nil {
				t.Fatalf("run: %v", err)
			}
			commit0, exec1 := recorder.commitVersions[0], recorder.executionSnapshots[1]
			if len(commit0) != 1 || len(exec1) != 1 {
				t.Fatalf("commit versions of tx 0 %v, execution snapshots of tx 1 %v: want one each", commit0, exec1)
			}
			if visible := commit0[0] < exec1[0]; visible != tc.visible {
				t.Fatalf("tx 0 committed at gas %d, tx 1 executed from gas %d: writes visible %t, want %t", versionGas(commit0[0]), versionGas(exec1[0]), visible, tc.visible)
			}
		})
	}
}

// TestPrebuiltScheduleZeroValidationGasIsOne: a schedule laid out before
// validate tasks were charged more than commitTx's last gas leaves
// ValidationGas 0, which the executor takes as 1: V(i) commits at its start.
func TestPrebuiltScheduleZeroValidationGasIsOne(t *testing.T) {
	recorder := newRuntimeRecorder(nil)
	sched := singleWorkerStandardSchedule(2)
	if sched.ValidationGas != 0 {
		t.Fatalf("standard schedule has ValidationGas %d, want 0", sched.ValidationGas)
	}
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(2, recorder), sched)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	for i, p := range sched.Txs {
		if got := recorder.commitVersions[i]; len(got) != 1 || versionGas(got[0]) != p.Validate.Gas {
			t.Fatalf("tx %d commit versions %v, want one at V(%d).Gas %d", i, got, i, p.Validate.Gas)
		}
	}
}

// ---------- Equivalence and re-execution tests ----------

func TestPrebuiltScheduleEquivalenceReceipts(t *testing.T) {
	recAlgo := newRuntimeRecorder(nil)
	algo, err := newDeterministicTestExecutor(Config{Workers: 1}, newTestRuntime(3, recAlgo))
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

// TestPrebuiltScheduleReexecutionInLastTx: a failed validation that triggers
// re-execution does not break the run if there is no follow-on task on the
// same worker (the re-execution's gas overrun has nothing to collide with).
func TestPrebuiltScheduleReexecutionInLastTx(t *testing.T) {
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

// TestPrebuiltScheduleReexecutionInvalidatesScheduleForLaterTasks: when
// re-execution overshoots the next task's scheduled start, Rule 1 backwards
// rejects the schedule.
func TestPrebuiltScheduleReexecutionInvalidatesScheduleForLaterTasks(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{0: true}) // V(0) fails once → re-exec
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(2, recorder), singleWorkerStandardSchedule(2))
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	_, runErr := ex.Run(context.Background())
	var se *ScheduleInvalidError
	if !errors.As(runErr, &se) || se.Stage != "runtime" {
		t.Fatalf("expected runtime ScheduleInvalidError, got %v", runErr)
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
	// Trip a Rule 3 runtime ScheduleInvalidError: V(0) on worker 1 at gas 0,
	// while E(0) on worker 0 finishes far above V(0)'s position.
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: 0, WorkerID: 1}},
	}}
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 2}, runtimeCfg, sched)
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
	if _, err := takeCurrentSchedule(); err == nil {
		t.Fatal("expected second take to fail")
	}
}

func TestFactoryByTypeRegistersPrebuilt(t *testing.T) {
	if FactoryByType(ExecutorTypeDeterministicPrebuilt) == nil {
		t.Fatal("factory not registered")
	}
}

// ---------- Liveness ----------

func TestPrebuiltScheduleLivenessManySameWorkerWaits(t *testing.T) {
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

// TestPrebuiltScheduleLivenessChainedMultiWorker stresses the cascading
// V-dependency wait across two workers: V(i) waits on V(i-1) which lives on
// the OTHER worker. The liveness argument requires the chain to terminate
// bottom-up; if Rule 3 had a hole, this test would deadlock.
//
// Schedule (worker assignments alternate, gas matches natural progression):
//
//	tx 0: E@(0,W0), V@(ptPre+1_000,W0)               worker 0 advances to gas ptPre+1_001
//	tx 1: E@(0,W1), V@(ptPre+2_000,W1)               worker 1 advances to gas ptPre+2_001
//	tx 2: E@(ptPre+1_001,W0), V@(2*ptPre+4_001,W0)   worker 0 advances to gas 2*ptPre+4_002
//	tx 3: E@(ptPre+2_001,W1), V@(2*ptPre+6_001,W1)   worker 1 advances to gas 2*ptPre+6_002
//
// Every V(i) waits on V(i-1) which is on a different worker; the chain only
// terminates because each successive predecessor's worker actually completes
// its task body.
func TestPrebuiltScheduleLivenessChainedMultiWorker(t *testing.T) {
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: ptPre + 1_000, WorkerID: 0}},
		{Execute: TaskSlot{Gas: 0, WorkerID: 1}, Validate: TaskSlot{Gas: ptPre + 2_000, WorkerID: 1}},
		{Execute: TaskSlot{Gas: ptPre + 1_001, WorkerID: 0}, Validate: TaskSlot{Gas: 2*ptPre + 4_001, WorkerID: 0}},
		{Execute: TaskSlot{Gas: ptPre + 2_001, WorkerID: 1}, Validate: TaskSlot{Gas: 2*ptPre + 6_001, WorkerID: 1}},
	}}
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 2}, newTestRuntime(4, newRuntimeRecorder(nil)), sched)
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
		t.Fatal("executor did not finish within 2s — possible liveness regression in chained cross-worker V dependencies")
	}
}

// TestPrebuiltScheduleStopBreaksWaits: if one worker hits a Rule 1 backwards
// error (e.g. from reexecution), the stop signal must break every other
// worker's wait, so the run terminates rather than livelocking.
func TestPrebuiltScheduleStopBreaksWaits(t *testing.T) {
	// 2 workers. Tx 0 on worker 0: V(0) fails once → reexecution → worker 0's
	// gas overshoots V(0).Gas + 1 = ptPre + 1_001. The next task on worker 0
	// is E(2)@(ptPre + 1_001), so Rule 1 backwards fires immediately.
	//
	// Tx 1 is entirely on worker 1; without the stop signal, worker 1 would
	// proceed to V(1) and wait forever on V(0) (whose worker has aborted).
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: ptPre + 1_000, WorkerID: 0}},
		{Execute: TaskSlot{Gas: 0, WorkerID: 1}, Validate: TaskSlot{Gas: ptPre + 2_000, WorkerID: 1}},
		{Execute: TaskSlot{Gas: ptPre + 1_001, WorkerID: 0}, Validate: TaskSlot{Gas: 2*ptPre + 4_001, WorkerID: 0}},
	}}
	recorder := newRuntimeRecorder(map[int]bool{0: true}) // V(0) fails once
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 2}, newTestRuntime(3, recorder), sched)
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
		if err == nil {
			t.Fatal("expected error from Rule 1 backwards on worker 0")
		}
		var se *ScheduleInvalidError
		if !errors.As(err, &se) || se.Stage != "runtime" {
			t.Fatalf("expected runtime ScheduleInvalidError, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("executor did not finish within 2s — stop signal did not propagate to waiters")
	}
}

// ---------- Helpers ----------

// singleWorkerStandardSchedule returns a 1-worker schedule whose every gas
// value matches the worker's natural live gas progression under the default
// test runtime (ptPre pre-charge, exec bump 1000*(i+1), commit estimate 0,
// commit progress bump 1):
//
//	tx i:
//	  E(i).Gas = curGas
//	  V(i).Gas = curGas + ptPre + 1000*(i+1)  (== E(i)'s end gas)
//	  next curGas = V(i).Gas + 1               (commit progress bump)
//
// Every task pops at the worker's current gas — no advance, no error.
func singleWorkerStandardSchedule(n int) *Schedule {
	return singleWorkerScheduleWithValidationGas(n, 0)
}

// singleWorkerScheduleWithValidationGas is singleWorkerStandardSchedule for a
// schedule whose validate tasks each advance the worker's clock by
// validationGas (0 taken as 1), so that tx i+1 starts at V(i).Gas +
// validationGas.
func singleWorkerScheduleWithValidationGas(n int, validationGas uint64) *Schedule {
	txs := make([]TxPlacement, 0, n)
	curGas := uint64(0)
	for i := 0; i < n; i++ {
		execStart := curGas
		validateStart := execStart + ptPre + uint64(1000*(i+1))
		txs = append(txs, TxPlacement{
			Execute:  TaskSlot{Gas: execStart, WorkerID: 0},
			Validate: TaskSlot{Gas: validateStart, WorkerID: 0},
		})
		curGas = validateStart + max(validationGas, 1)
	}
	return &Schedule{Txs: txs, ValidationGas: validationGas}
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
