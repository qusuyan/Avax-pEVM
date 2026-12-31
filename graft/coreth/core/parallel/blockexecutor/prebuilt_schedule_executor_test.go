package blockexecutor

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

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
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: 22_000, WorkerID: 0}},
	}}
	_, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(2, newRuntimeRecorder(nil)), sched)
	requireParseError(t, err, "schedule has 1 tx placements, expected 2")
}

func TestPrebuiltScheduleRejectsOutOfRangeWorker(t *testing.T) {
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 2}, Validate: TaskSlot{Gas: 22_000, WorkerID: 0}},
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
// 30_000 (above E(0)'s natural end at 22_000). Rule 1 fast-forwards the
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
// 21_500, but E(0) finishes at gas 22_000. The worker has already passed the
// scheduled start; the schedule can't be honored.
func TestPrebuiltScheduleRule1BackwardsReturnsError(t *testing.T) {
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: 21_500, WorkerID: 0}},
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
	// runs tx 0: E at 0, V at 22_000. Worker 1 runs tx 1: E at 0 (worker 1's
	// natural start), V at 23_000 (E(1)'s end gas, since tx 1's exec bump is
	// 2000).
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: 22_000, WorkerID: 0}},
		{Execute: TaskSlot{Gas: 0, WorkerID: 1}, Validate: TaskSlot{Gas: 23_000, WorkerID: 1}},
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
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: 22_000, WorkerID: 0}},
		{Execute: TaskSlot{Gas: 0, WorkerID: 1}, Validate: TaskSlot{Gas: 23_000, WorkerID: 1}},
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
	// finishes at packed position (22_000, 0), far above myPos. Rule 3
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
	// Schedule V(1) on worker 0 at gas 22_001 (worker 0's natural gas after
	// V(0)'s commit). E(1) on worker 1 finishes at packed position (23_000, 1),
	// which is above V(1)'s myPos (22_001, 0). Rule 3 fires for E(1).
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: 22_000, WorkerID: 0}},
		{Execute: TaskSlot{Gas: 0, WorkerID: 1}, Validate: TaskSlot{Gas: 22_001, WorkerID: 0}},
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
//	tx 0: E@(0,W0), V@(22_000,W0)         worker 0 advances to gas 22_001
//	tx 1: E@(0,W1), V@(23_000,W1)         worker 1 advances to gas 23_001
//	tx 2: E@(22_001,W0), V@(46_001,W0)    worker 0 advances to gas 46_002
//	tx 3: E@(23_001,W1), V@(48_001,W1)    worker 1 advances to gas 48_002
//
// Every V(i) waits on V(i-1) which is on a different worker; the chain only
// terminates because each successive predecessor's worker actually completes
// its task body.
func TestPrebuiltScheduleLivenessChainedMultiWorker(t *testing.T) {
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: 22_000, WorkerID: 0}},
		{Execute: TaskSlot{Gas: 0, WorkerID: 1}, Validate: TaskSlot{Gas: 23_000, WorkerID: 1}},
		{Execute: TaskSlot{Gas: 22_001, WorkerID: 0}, Validate: TaskSlot{Gas: 46_001, WorkerID: 0}},
		{Execute: TaskSlot{Gas: 23_001, WorkerID: 1}, Validate: TaskSlot{Gas: 48_001, WorkerID: 1}},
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
	// gas overshoots V(0).Gas + 1 = 22_001. The next task on worker 0 is
	// E(2)@(22_001), so Rule 1 backwards fires immediately.
	//
	// Tx 1 is entirely on worker 1; without the stop signal, worker 1 would
	// proceed to V(1) and wait forever on V(0) (whose worker has aborted).
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: 22_000, WorkerID: 0}},
		{Execute: TaskSlot{Gas: 0, WorkerID: 1}, Validate: TaskSlot{Gas: 23_000, WorkerID: 1}},
		{Execute: TaskSlot{Gas: 22_001, WorkerID: 0}, Validate: TaskSlot{Gas: 46_001, WorkerID: 0}},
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

// ---------- Skip mode ----------

// TestPrebuiltScheduleSkipInvalidLateExecuteDropsTx: E(1) is scheduled at
// 22_000, but V(0)'s commit leaves worker 0 at 22_001. Under
// PrebuiltSkipInvalid all of tx 1 is dropped: E(1) never runs, V(1) is
// skipped, and V(2) walks back past tx 1 to V(0).
func TestPrebuiltScheduleSkipInvalidLateExecuteDropsTx(t *testing.T) {
	recorder := newRuntimeRecorder(nil)
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: 22_000, WorkerID: 0}},
		{Execute: TaskSlot{Gas: 22_000, WorkerID: 0}, Validate: TaskSlot{Gas: 50_000, WorkerID: 0}},
		{Execute: TaskSlot{Gas: 50_000, WorkerID: 0}, Validate: TaskSlot{Gas: 74_000, WorkerID: 0}},
	}}
	cfg := Config{Workers: 1, PrebuiltSkipInvalid: true}
	ex, err := newPrebuiltScheduleExecutor(cfg, newTestRuntime(3, recorder), sched)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	res, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	requireSkippedTxs(t, res, recorder, 3, 1)
	if got := recorder.execCalls[1]; got != 0 {
		t.Fatalf("E(1) ran %d times, want 0", got)
	}
	// Cumulative gas covers only the transactions that remain.
	if got, want := res.Receipts[2].CumulativeGasUsed, res.Receipts[0].GasUsed+res.Receipts[2].GasUsed; got != want {
		t.Fatalf("receipt 2 cumulative gas = %d, want %d", got, want)
	}
}

// TestPrebuiltScheduleSkipInvalidLateValidateSkipsTx: V(1) is scheduled at
// 22_500 on worker 1, below E(1)'s end at 23_000. Under PrebuiltSkipInvalid
// tx 1 is skipped (E(1) ran but nothing is committed), and V(2) on worker 1
// walks back past tx 1 to V(0) on worker 0.
func TestPrebuiltScheduleSkipInvalidLateValidateSkipsTx(t *testing.T) {
	recorder := newRuntimeRecorder(nil)
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: 22_000, WorkerID: 0}},
		{Execute: TaskSlot{Gas: 0, WorkerID: 1}, Validate: TaskSlot{Gas: 22_500, WorkerID: 1}},
		{Execute: TaskSlot{Gas: 23_000, WorkerID: 1}, Validate: TaskSlot{Gas: 47_000, WorkerID: 1}},
	}}
	cfg := Config{Workers: 2, PrebuiltSkipInvalid: true}
	ex, err := newPrebuiltScheduleExecutor(cfg, newTestRuntime(3, recorder), sched)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	res, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	requireSkippedTxs(t, res, recorder, 3, 1)
	if got := recorder.execCalls[1]; got != 1 {
		t.Fatalf("E(1) ran %d times, want 1", got)
	}
}

// TestPrebuiltScheduleSkipInvalidRule3SkipsTx: V(0) on worker 1 at gas 0
// precedes E(0)'s end on worker 0, the Rule 3 violation of
// TestPrebuiltScheduleRule3RuntimePredecessorFinishedLate. Under
// PrebuiltSkipInvalid tx 0 is skipped instead of aborting the block.
func TestPrebuiltScheduleSkipInvalidRule3SkipsTx(t *testing.T) {
	recorder := newRuntimeRecorder(nil)
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: 0, WorkerID: 1}},
	}}
	cfg := Config{Workers: 2, PrebuiltSkipInvalid: true}
	ex, err := newPrebuiltScheduleExecutor(cfg, newTestRuntime(1, recorder), sched)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	res, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	requireSkippedTxs(t, res, recorder, 1, 0)
}

// TestPrebuiltScheduleSkipFailedSkipsInsteadOfReexecuting: V(0) fails
// validation once. Without the flag, its reexecution overruns E(1)'s slot and
// the block aborts (TestPrebuiltScheduleReexecutionInvalidatesScheduleForLaterTasks).
// Under PrebuiltSkipFailed tx 0 is skipped without reexecution, so V(0) stays
// in its slot and tx 1 commits.
func TestPrebuiltScheduleSkipFailedSkipsInsteadOfReexecuting(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{0: true})
	cfg := Config{Workers: 1, PrebuiltSkipFailed: true}
	ex, err := newPrebuiltScheduleExecutor(cfg, newTestRuntime(2, recorder), singleWorkerStandardSchedule(2))
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	res, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	requireSkippedTxs(t, res, recorder, 2, 0)
	if got := recorder.execCalls[0]; got != 1 {
		t.Fatalf("tx 0 executed %d times, want 1 (no reexecution)", got)
	}
}

// ---------- Helpers ----------

// requireSkippedTxs checks that exactly the skipped transactions have a nil
// receipt and that the others committed in transaction order.
func requireSkippedTxs(t *testing.T, res RunResult, recorder *runtimeRecorder, txCount int, skipped ...int) {
	t.Helper()
	if len(res.Receipts) != txCount {
		t.Fatalf("got %d receipts, want %d", len(res.Receipts), txCount)
	}
	var wantCommits []int
	for i, r := range res.Receipts {
		isSkipped := slices.Contains(skipped, i)
		if (r == nil) != isSkipped {
			t.Fatalf("receipt %d = %v, want nil exactly for skipped txs %v", i, r, skipped)
		}
		if !isSkipped {
			wantCommits = append(wantCommits, i)
		}
	}
	if !slices.Equal(recorder.commitOrder, wantCommits) {
		t.Fatalf("commit order = %v, want %v", recorder.commitOrder, wantCommits)
	}
}

// singleWorkerStandardSchedule returns a 1-worker schedule whose every gas
// value matches the worker's natural live gas progression under the default
// test runtime (TxGas 21_000 pre-charge, exec bump 1000*(i+1), commit
// estimate 0, commit progress bump 1):
//
//	tx i:
//	  E(i).Gas = curGas
//	  V(i).Gas = curGas + 21_000 + 1000*(i+1)  (== E(i)'s end gas)
//	  next curGas = V(i).Gas + 1               (commit progress bump)
//
// Every task pops at the worker's current gas — no advance, no error.
func singleWorkerStandardSchedule(n int) *Schedule {
	txs := make([]TxPlacement, 0, n)
	curGas := uint64(0)
	for i := 0; i < n; i++ {
		execStart := curGas
		validateStart := execStart + 21_000 + uint64(1000*(i+1))
		txs = append(txs, TxPlacement{
			Execute:  TaskSlot{Gas: execStart, WorkerID: 0},
			Validate: TaskSlot{Gas: validateStart, WorkerID: 0},
		})
		curGas = validateStart + 1
	}
	return &Schedule{Txs: txs}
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
