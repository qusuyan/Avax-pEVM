package blockexecutor

import (
	"context"
	"fmt"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
)

func TestSequentialValidateExecutorCommitOrder(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := newSequentialValidateExecutor(Config{Workers: 4}, newTestRuntime(6, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	result, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("executor run failed: %v", err)
	}
	if len(result.Receipts) != 6 {
		t.Fatalf("unexpected receipt length: got %d want 6", len(result.Receipts))
	}
	if len(recorder.commitOrder) != 6 {
		t.Fatalf("unexpected commit length: got %d want 6", len(recorder.commitOrder))
	}
	for i, got := range recorder.commitOrder {
		if got != i {
			t.Fatalf("unexpected commit order at %d: got %d want %d", i, got, i)
		}
	}
}

func TestValidateTxDetectsCommittedWriteBetweenExecutionAndValidation(t *testing.T) {
	runtimeCfg := newMVCCRuntimeForValidationConflict(t)
	core, err := newSharedTestExecutorCore(runtimeCfg, 1)
	if err != nil {
		t.Fatalf("new executor core failed: %v", err)
	}

	tx1, err := core.executeTx(context.Background(), 0, 0, 1)
	if err != nil {
		t.Fatalf("tx1 execute failed: %v", err)
	}
	defer core.releaseExecutionData(tx1)

	tx2, err := core.executeTx(context.Background(), 0, 1, 1)
	if err != nil {
		t.Fatalf("tx2 execute failed: %v", err)
	}
	defer core.releaseExecutionData(tx2)

	valid, err := core.validateTx(context.Background(), 0, tx1, 0, 11)
	if err != nil {
		t.Fatalf("tx1 validate failed: %v", err)
	}
	if !valid {
		t.Fatal("expected tx1 validation at version 11 to succeed")
	}

	if _, err := core.commitTx(0, tx1, 11, 0); err != nil {
		t.Fatalf("tx1 commit failed: %v", err)
	}

	valid, err = core.validateTx(context.Background(), 1, tx2, 0, 12)
	if err != nil {
		t.Fatalf("tx2 validate failed: %v", err)
	}
	if valid {
		t.Fatal("expected tx2 validation at version 12 to fail after tx1 committed at version 11")
	}
}

func TestValidationNeedsTaggedSnapshotAtSameGasBoundary(t *testing.T) {
	runtimeCfg := newMVCCRuntimeForValidationConflict(t)
	core, err := newSharedTestExecutorCore(runtimeCfg, 1)
	if err != nil {
		t.Fatalf("new executor core failed: %v", err)
	}

	execVersion := startVersionForWorkerGas(1)
	tx1, err := core.executeTx(context.Background(), 0, 0, execVersion)
	if err != nil {
		t.Fatalf("tx1 execute failed: %v", err)
	}
	defer core.releaseExecutionData(tx1)

	tx2, err := core.executeTx(context.Background(), 0, 1, execVersion)
	if err != nil {
		t.Fatalf("tx2 execute failed: %v", err)
	}
	defer core.releaseExecutionData(tx2)

	tx1CommitVersion := commitVersionForWorkerGas(11, 0)
	valid, err := core.validateTx(context.Background(), 0, tx1, 0, tx1CommitVersion)
	if err != nil {
		t.Fatalf("tx1 validate failed: %v", err)
	}
	if !valid {
		t.Fatal("expected tx1 validation at tagged version to succeed")
	}
	if _, err := core.commitTx(0, tx1, tx1CommitVersion, 0); err != nil {
		t.Fatalf("tx1 commit failed: %v", err)
	}

	startSnapshotAtValidation := startVersionForWorkerGas(11)
	valid, err = core.validateTx(context.Background(), 1, tx2, 0, startSnapshotAtValidation)
	if err != nil {
		t.Fatalf("tx2 start-snapshot validation failed: %v", err)
	}
	if !valid {
		t.Fatal("expected tx2 validation with (gas,0) snapshot to succeed and miss tx1's same-gas write")
	}

	taggedValidationVersion := commitVersionForWorkerGas(11, 1)
	valid, err = core.validateTx(context.Background(), 1, tx2, 0, taggedValidationVersion)
	if err != nil {
		t.Fatalf("tx2 tagged validation failed: %v", err)
	}
	if valid {
		t.Fatal("expected tx2 tagged validation to fail once tx1's same-gas commit is included")
	}
}

func TestValidateFailureReexecutionSeesCommittedPredecessor(t *testing.T) {
	observed := make(map[int][]uint64)
	runtimeCfg := newMVCCRuntimeForReexecutionVisibility(t, observed)
	core, err := newSharedTestExecutorCore(runtimeCfg, 1)
	if err != nil {
		t.Fatalf("new executor core failed: %v", err)
	}

	tx1, err := core.executeTx(context.Background(), 0, 0, parallel.ObjectVersion(1<<deterministicVersionIndexShift))
	if err != nil {
		t.Fatalf("tx1 execute failed: %v", err)
	}
	defer core.releaseExecutionData(tx1)

	tx2, err := core.executeTx(context.Background(), 0, 1, parallel.ObjectVersion(1<<deterministicVersionIndexShift))
	if err != nil {
		t.Fatalf("tx2 execute failed: %v", err)
	}
	defer core.releaseExecutionData(tx2)

	if got := observed[1]; len(got) != 1 || got[0] != 10 {
		t.Fatalf("unexpected initial tx2 read: got %v want [10]", got)
	}

	tx1Version := parallel.ObjectVersion(11<<deterministicVersionIndexShift | 1)
	valid, err := core.validateTx(context.Background(), 0, tx1, 0, tx1Version)
	if err != nil {
		t.Fatalf("tx1 validate failed: %v", err)
	}
	if !valid {
		t.Fatal("expected tx1 validation to succeed")
	}
	if _, err := core.commitTx(0, tx1, tx1Version, 0); err != nil {
		t.Fatalf("tx1 commit failed: %v", err)
	}

	tx2Version := parallel.ObjectVersion(12<<deterministicVersionIndexShift | 2)
	valid, err = core.validateTx(context.Background(), 1, tx2, 0, tx2Version)
	if err != nil {
		t.Fatalf("tx2 validate failed: %v", err)
	}
	if valid {
		t.Fatal("expected tx2 validation to fail after tx1 commit")
	}

	reexecTx2, err := core.executeTx(context.Background(), 0, 1, tx2Version)
	if err != nil {
		t.Fatalf("tx2 reexecute failed: %v", err)
	}
	defer core.releaseExecutionData(reexecTx2)

	if got := observed[1]; len(got) != 2 || got[1] != 1 {
		t.Fatalf("expected tx2 reexecution to observe tx1 write, got %v", got)
	}
}

func TestSequentialValidateExecutorDirectRerunOnValidationFailure(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{2: true})
	ex, err := newSequentialValidateExecutor(Config{Workers: 3}, newTestRuntime(5, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	result, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("executor run failed: %v", err)
	}
	if len(result.Receipts) != 5 {
		t.Fatalf("unexpected receipt length: got %d want 5", len(result.Receipts))
	}
	if recorder.execCalls[2] != 2 {
		t.Fatalf("expected tx 2 to re-execute once, got %d", recorder.execCalls[2])
	}
}

func TestSequentialValidateExecutorPropagatesExecutionError(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	recorder.execHook = func(_ context.Context, txIndex int) error {
		if txIndex == 1 {
			return fmt.Errorf("boom")
		}
		return nil
	}
	ex, err := newSequentialValidateExecutor(Config{Workers: 2}, newTestRuntime(3, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err == nil {
		t.Fatalf("expected error, got nil")
	}
}

func TestSequentialValidateExecutorPassesWorkerContextToValidate(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := newSequentialValidateExecutor(Config{Workers: 2}, newTestRuntime(4, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}
	for txIndex := 0; txIndex < 4; txIndex++ {
		workers := recorder.validateWorkers[txIndex]
		if len(workers) == 0 {
			t.Fatalf("expected validate worker for tx %d", txIndex)
		}
		for _, workerID := range workers {
			if workerID < 0 || workerID >= 2 {
				t.Fatalf("unexpected validate worker ID %d for tx %d", workerID, txIndex)
			}
		}
	}
}

func TestSequentialValidateExecutorParsesEachTxOnceAcrossReexecution(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{1: true})
	ex, err := newSequentialValidateExecutor(Config{Workers: 2}, newTestRuntime(3, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}
	for txIndex := 0; txIndex < 3; txIndex++ {
		if recorder.parseCalls[txIndex] != 1 {
			t.Fatalf("expected tx %d to parse once, got %d", txIndex, recorder.parseCalls[txIndex])
		}
	}
}

func TestSequentialValidateExecutorUsesDistinctValidationSnapshots(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := newSequentialValidateExecutor(Config{Workers: 2}, newTestRuntime(3, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}
	for txIndex := 0; txIndex < 3; txIndex++ {
		gotExec := recorder.executionSnapshots[txIndex]
		gotValidate := recorder.validationSnapshots[txIndex]
		gotCommit := recorder.commitVersions[txIndex]
		if len(gotExec) != 1 || len(gotValidate) != 1 || len(gotCommit) != 1 {
			t.Fatalf("unexpected version counts for tx %d: exec=%v validate=%v commit=%v", txIndex, gotExec, gotValidate, gotCommit)
		}
		if gotValidate[0] == gotExec[0] {
			t.Fatalf("tx %d validation reused execution snapshot %d", txIndex, gotValidate[0])
		}
		if gotValidate[0] != gotCommit[0] {
			t.Fatalf("tx %d validation version mismatch: got %d want %d", txIndex, gotValidate[0], gotCommit[0])
		}
	}
}

func TestSequentialExecutorCommitOrder(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := newSequentialExecutor(newTestRuntime(4, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	result, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("executor run failed: %v", err)
	}
	if len(result.Receipts) != 4 {
		t.Fatalf("unexpected receipt length: got %d want 4", len(result.Receipts))
	}
	if len(recorder.validateCalls) != 0 {
		t.Fatalf("sequential executor should not validate, got %d calls", len(recorder.validateCalls))
	}
	for i, got := range recorder.commitOrder {
		if got != i {
			t.Fatalf("unexpected commit order at %d: got %d want %d", i, got, i)
		}
	}
}

func TestSequentialExecutorIgnoresValidateFailures(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{1: true})
	ex, err := newSequentialExecutor(newTestRuntime(3, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}
	if recorder.execCalls[1] != 1 {
		t.Fatalf("expected tx 1 to execute once, got %d", recorder.execCalls[1])
	}
}
