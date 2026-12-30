package blockexecutor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/vm"
)

func TestDeterministicExecutorSamplesVersionsFromWorkerGas(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := newDeterministicTestExecutor(Config{Workers: 1}, newTestRuntime(3, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}

	wantStart := []parallel.ObjectVersion{
		startVersionForWorkerGas(0),
	}
	for txIndex := 0; txIndex < 3; txIndex++ {
		gotStart := recorder.executionSnapshots[txIndex]
		if len(gotStart) != 1 {
			t.Fatalf("unexpected start versions for tx %d: got %v", txIndex, gotStart)
		}
		gotValidate := recorder.validationSnapshots[txIndex]
		if len(gotValidate) != 1 {
			t.Fatalf("unexpected validation versions for tx %d: got %v", txIndex, gotValidate)
		}
		gotCommit := recorder.commitVersions[txIndex]
		if len(gotCommit) != 1 {
			t.Fatalf("unexpected commit versions for tx %d: got %v", txIndex, gotCommit)
		}
		if txIndex == 0 && gotStart[0] != wantStart[0] {
			t.Fatalf("unexpected first start version: got %d want %d", gotStart[0], wantStart[0])
		}
		if txIndex > 0 && versionGas(gotStart[0]) != versionGas(recorder.commitVersions[txIndex-1][0])+1 {
			t.Fatalf("tx %d start gas %d does not match previous commit gas plus progress bump %d", txIndex, versionGas(gotStart[0]), versionGas(recorder.commitVersions[txIndex-1][0])+1)
		}
		if want := recorder.execEndGas[txIndex][0]; versionGas(gotCommit[0]) != want {
			t.Fatalf("tx %d commit gas mismatch: got %d want %d", txIndex, versionGas(gotCommit[0]), want)
		}
		if gotValidate[0] != gotCommit[0] {
			t.Fatalf("tx %d validation version mismatch: got %d want %d", txIndex, gotValidate[0], gotCommit[0])
		}
		if gotValidate[0] == gotStart[0] {
			t.Fatalf("tx %d validation reused execution snapshot %d", txIndex, gotValidate[0])
		}
		if versionIndex(gotCommit[0]) != uint64(txIndex+1) {
			t.Fatalf("tx %d commit index mismatch: got %d want %d", txIndex, versionIndex(gotCommit[0]), txIndex+1)
		}
	}
}

func TestDeterministicExecutorRecordsWorkerRunAndSpinWaitMetrics(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := newDeterministicTestExecutor(Config{Workers: 2}, newTestRuntime(4, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	res, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("executor run failed: %v", err)
	}
	if res.TotalWorkerRunTime <= 0 {
		t.Fatalf("expected positive total worker run time, got %v", res.TotalWorkerRunTime)
	}
	if res.TotalSpinWaitTime < 0 {
		t.Fatalf("spin-wait time must be non-negative, got %v", res.TotalSpinWaitTime)
	}
	// Spin-waiting happens inside acquireNextTask, which is part of each
	// worker's lifetime, so it can never exceed the summed worker run time.
	if res.TotalSpinWaitTime > res.TotalWorkerRunTime {
		t.Fatalf("spin-wait %v exceeds total worker run time %v", res.TotalSpinWaitTime, res.TotalWorkerRunTime)
	}
}

func TestDeterministicExecutorCommitVersionUsesPrechargedCommitGas(t *testing.T) {
	const commitGas = uint64(77)
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(2, recorder)
	runtimeCfg.TxnStateFactory = func(base parallel.BlockState, txHash common.Hash, txIndex int, workerID int, snapshotVersion parallel.ObjectVersion) parallel.TxnState {
		return &fixedEstimateTxnState{
			recordingTxnState: &recordingTxnState{
				TxnState: parallel.NewParallelBaseTxnState(base, txHash, txIndex, workerID, snapshotVersion),
				recorder: recorder,
				txIndex:  txIndex,
			},
			estimate: commitGas,
		}
	}

	ex, err := newDeterministicTestExecutor(Config{Workers: 1}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}

	tx0Commit := recorder.commitVersions[0]
	if len(tx0Commit) != 1 {
		t.Fatalf("unexpected tx0 commit versions: %v", tx0Commit)
	}
	if got, want := versionGas(tx0Commit[0]), recorder.execEndGas[0][0]+commitGas; got != want {
		t.Fatalf("tx0 commit gas = %d, want execution end gas + commit gas = %d", got, want)
	}
	tx1Start := recorder.executionSnapshots[1]
	if len(tx1Start) != 1 {
		t.Fatalf("unexpected tx1 start versions: %v", tx1Start)
	}
	if got, want := versionGas(tx1Start[0]), versionGas(tx0Commit[0])+1; got != want {
		t.Fatalf("tx1 start gas = %d, want tx0 commit gas + progress bump = %d", got, want)
	}
}

func TestDeterministicExecutorRespectsMinGasGating(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := newDeterministicTestExecutor(Config{Workers: 2}, newTestRuntime(3, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}

	got := []int{
		recorder.execWorkers[0][0],
		recorder.execWorkers[1][0],
		recorder.execWorkers[2][0],
	}
	want := []int{0, 1, 0}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("unexpected execute worker sequence: got %v want %v", got, want)
		}
	}
}

func TestDeterministicExecutorWorkerPositionBreaksGasTiesByWorkerID(t *testing.T) {
	if got, want := workerPositionForGas(7, 0), workerPositionForGas(7, 1); got >= want {
		t.Fatalf("expected lower worker ID to sort earlier at same gas: w0=%d w1=%d", got, want)
	}
	if got, want := workerPositionForGas(6, 10), workerPositionForGas(7, 0); got >= want {
		t.Fatalf("expected lower gas to sort earlier regardless of worker ID: gas6=%d gas7=%d", got, want)
	}
}

func TestDeterministicExecutorLeastGasSchedulingBreaksTiesByWorkerID(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(1, recorder)
	core, err := newSharedTestExecutorCore(runtimeCfg, 2)
	if err != nil {
		t.Fatalf("new executor core: %v", err)
	}
	ex := &DeterministicExecutor{
		core:       core,
		txMeta:     make([]slotMeta, 1),
		txExecData: make([]slotData, 1),
	}
	workerDone := make([]atomic.Bool, 2)

	bumpTopLevelGasConsumed(core.evmByWorker[0], 200)
	bumpTopLevelGasConsumed(core.evmByWorker[1], 200)

	canSchedule0, err := ex.isLeastGasWorker(0, 200, workerDone)
	if err != nil {
		t.Fatalf("isLeastGasWorker worker 0: %v", err)
	}
	if !canSchedule0 {
		t.Fatal("expected worker 0 to win equal-gas tie")
	}

	canSchedule1, err := ex.isLeastGasWorker(1, 200, workerDone)
	if err != nil {
		t.Fatalf("isLeastGasWorker worker 1: %v", err)
	}
	if canSchedule1 {
		t.Fatal("expected worker 1 to lose equal-gas tie to lower worker ID")
	}
}

func TestDeterministicExecutorRejectsTooManyWorkersForPackedOrdering(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	_, err := newDeterministicTestExecutor(Config{Workers: deterministicVersionIndexLimit}, newTestRuntime(1, recorder))
	if err == nil {
		t.Fatal("expected too-many-workers configuration to fail")
	}
}

func TestDeterministicExecutorRejectsTooManyTransactionsForPackedOrdering(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	_, err := newDeterministicTestExecutor(Config{Workers: 1}, newTestRuntime(deterministicVersionIndexLimit, recorder))
	if err == nil {
		t.Fatal("expected too-many-transactions configuration to fail")
	}
}

func TestDeterministicExecutorChainsValidationOnCurrentWorker(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	tx1Executed := make(chan struct{})
	releaseTx0 := make(chan struct{})
	var once sync.Once

	runtimeCfg := newTestRuntime(2, recorder)
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		if txIndex == 0 {
			bumpTopLevelGasConsumed(evm, 3000)
			<-releaseTx0
		} else {
			bumpTopLevelGasConsumed(evm, uint64(1000*(txIndex+1)))
		}
		recorder.mu.Lock()
		recorder.execCalls[txIndex]++
		recorder.execWorkers[txIndex] = append(recorder.execWorkers[txIndex], workerID)
		recorder.execEndGas[txIndex] = append(recorder.execEndGas[txIndex], evm.TopLevelGasConsumed())
		recorder.events = append(recorder.events, fmt.Sprintf("exec:%d:w%d", txIndex, workerID))
		recorder.mu.Unlock()
		if txIndex == 1 {
			once.Do(func() { close(tx1Executed) })
		}
		return &ExecutionResult{GasUsed: uint64(txIndex + 1)}, nil
	}

	ex, err := newDeterministicTestExecutor(Config{Workers: 2}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := ex.Run(context.Background())
		done <- err
	}()

	select {
	case <-tx1Executed:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for tx1 execution")
	}
	close(releaseTx0)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("executor run failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for executor completion")
	}

	workers := recorder.validateWorkers[1]
	if len(workers) != 1 || workers[0] != 0 {
		t.Fatalf("expected tx1 validation to stay on worker 0, got %v", workers)
	}
	validatePos := -1
	for i, event := range recorder.events {
		if event == "validate:1:w0" {
			validatePos = i
			break
		}
	}
	if validatePos == -1 {
		t.Fatalf("missing tx1 validation event in %v", recorder.events)
	}
}

func TestDeterministicExecutorValidationAfterPriorValidationStartsCanBeatLaterCommit(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	tx0ValidationStarted := make(chan struct{})
	tx2Executed := make(chan struct{})
	var validateOnce sync.Once
	var execOnce sync.Once

	runtimeCfg := newTestRuntime(3, recorder)
	recorder.validateHook = func(txIndex int, workerID int) {
		if txIndex == 0 {
			validateOnce.Do(func() { close(tx0ValidationStarted) })
		}
	}
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		if parsed.(int) != txIndex {
			return nil, fmt.Errorf("parsed tx mismatch")
		}
		switch txIndex {
		case 0:
			bumpTopLevelGasConsumed(evm, 3000)
		case 1:
			bumpTopLevelGasConsumed(evm, 2000)
		case 2:
			<-tx0ValidationStarted
			bumpTopLevelGasConsumed(evm, 3000)
			execOnce.Do(func() { close(tx2Executed) })
		}
		recorder.mu.Lock()
		recorder.execCalls[txIndex]++
		recorder.execWorkers[txIndex] = append(recorder.execWorkers[txIndex], workerID)
		recorder.execEndGas[txIndex] = append(recorder.execEndGas[txIndex], evm.TopLevelGasConsumed())
		recorder.events = append(recorder.events, fmt.Sprintf("exec:%d:w%d", txIndex, workerID))
		recorder.mu.Unlock()
		return &ExecutionResult{GasUsed: 1}, nil
	}

	ex, err := newDeterministicTestExecutor(Config{Workers: 2}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := ex.Run(context.Background())
		done <- err
	}()

	select {
	case <-tx2Executed:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for tx2 execution")
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("executor run failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for executor completion")
	}

	got := recorder.validateWorkers[1]
	if len(got) != 1 || got[0] != 0 {
		t.Fatalf("expected worker 0 to validate tx1 after prior validation started, got %v", got)
	}
	validatePos := -1
	commit2Pos := -1
	for i, event := range recorder.events {
		if event == "validate:1:w0" {
			validatePos = i
		}
		if event == "commit:2" {
			commit2Pos = i
		}
	}
	if validatePos == -1 || commit2Pos == -1 {
		t.Fatalf("missing expected events in %v", recorder.events)
	}
	if validatePos >= commit2Pos {
		t.Fatalf("expected tx1 validation to win before tx2 could commit, got events %v", recorder.events)
	}
}

func TestDeterministicExecutorPostCommitCanValidateSuccessorBeforeLeastGasTurn(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	tx0Committed := make(chan struct{})
	tx2Executed := make(chan struct{})
	var commitOnce sync.Once
	var execOnce sync.Once

	runtimeCfg := newTestRuntime(3, recorder)
	recorder.commitHook = func(txIndex int) {
		if txIndex == 0 {
			commitOnce.Do(func() { close(tx0Committed) })
		}
	}
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		if parsed.(int) != txIndex {
			return nil, fmt.Errorf("parsed tx mismatch")
		}
		switch txIndex {
		case 0:
			bumpTopLevelGasConsumed(evm, 3000)
		case 1:
			bumpTopLevelGasConsumed(evm, 2000)
		case 2:
			<-tx0Committed
			bumpTopLevelGasConsumed(evm, 3000)
			execOnce.Do(func() { close(tx2Executed) })
		}
		recorder.mu.Lock()
		recorder.execCalls[txIndex]++
		recorder.execWorkers[txIndex] = append(recorder.execWorkers[txIndex], workerID)
		recorder.execEndGas[txIndex] = append(recorder.execEndGas[txIndex], evm.TopLevelGasConsumed())
		recorder.events = append(recorder.events, fmt.Sprintf("exec:%d:w%d", txIndex, workerID))
		recorder.mu.Unlock()
		return &ExecutionResult{GasUsed: 1}, nil
	}

	ex, err := newDeterministicTestExecutor(Config{Workers: 2}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := ex.Run(context.Background())
		done <- err
	}()

	select {
	case <-tx2Executed:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for tx2 execution")
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("executor run failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for executor completion")
	}

	got := recorder.validateWorkers[1]
	if len(got) != 1 || got[0] != 0 {
		t.Fatalf("expected worker 0 to validate tx1 after tx0 commit, got %v", got)
	}
	validatePos := -1
	commit2Pos := -1
	for i, event := range recorder.events {
		if event == "validate:1:w0" {
			validatePos = i
		}
		if event == "commit:2" {
			commit2Pos = i
		}
	}
	if validatePos == -1 || commit2Pos == -1 {
		t.Fatalf("missing expected events in %v", recorder.events)
	}
	if validatePos >= commit2Pos {
		t.Fatalf("expected tx1 validation to win before tx2 could commit, got events %v", recorder.events)
	}
}

func TestDeterministicExecutorValidationOwnershipDoesNotDependOnPeerExecutionCompletion(t *testing.T) {
	testCases := []struct {
		name                    string
		releasePeerBeforeCommit bool
	}{
		{
			name:                    "peer execution finishes before earlier commit hands off validation",
			releasePeerBeforeCommit: true,
		},
		{
			name:                    "peer execution finishes after earlier commit misses validation handoff",
			releasePeerBeforeCommit: false,
		},
	}

	type outcome struct {
		validateWorker int
		events         []string
	}

	outcomes := make([]outcome, 0, len(testCases))

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			recorder := newRuntimeRecorder(map[int]bool{})
			tx1Started := make(chan struct{})
			tx1Finished := make(chan struct{})
			tx2Started := make(chan struct{})
			releaseTx0 := make(chan struct{})
			releaseTx1 := make(chan struct{})
			var startOnce sync.Once
			var finishOnce sync.Once
			var tx2Once sync.Once

			runtimeCfg := newTestRuntime(3, recorder)
			runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
				if parsed.(int) != txIndex {
					return nil, fmt.Errorf("parsed tx mismatch")
				}
				switch txIndex {
				case 0:
					bumpTopLevelGasConsumed(evm, 3000)
					<-releaseTx0
				case 1:
					startOnce.Do(func() { close(tx1Started) })
					bumpTopLevelGasConsumed(evm, 4000)
					<-releaseTx1
				case 2:
					tx2Once.Do(func() { close(tx2Started) })
					bumpTopLevelGasConsumed(evm, 1000)
				}
				recorder.mu.Lock()
				recorder.execCalls[txIndex]++
				recorder.execWorkers[txIndex] = append(recorder.execWorkers[txIndex], workerID)
				recorder.execEndGas[txIndex] = append(recorder.execEndGas[txIndex], evm.TopLevelGasConsumed())
				recorder.events = append(recorder.events, fmt.Sprintf("exec:%d:w%d", txIndex, workerID))
				recorder.mu.Unlock()
				if txIndex == 1 {
					finishOnce.Do(func() { close(tx1Finished) })
				}
				return &ExecutionResult{GasUsed: uint64(txIndex + 1)}, nil
			}

			ex, err := newDeterministicTestExecutor(Config{Workers: 2}, runtimeCfg)
			if err != nil {
				t.Fatalf("new executor failed: %v", err)
			}
			done := make(chan error, 1)
			go func() {
				_, err := ex.Run(context.Background())
				done <- err
			}()

			select {
			case <-tx1Started:
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for tx1 execution to start")
			}

			if tc.releasePeerBeforeCommit {
				close(releaseTx1)
				select {
				case <-tx1Finished:
				case <-time.After(2 * time.Second):
					t.Fatalf("timed out waiting for tx1 execution to finish")
				}
				close(releaseTx0)
			} else {
				close(releaseTx0)
				select {
				case <-tx2Started:
				case <-time.After(2 * time.Second):
					t.Fatalf("timed out waiting for worker 0 to miss tx1 validation and start tx2")
				}
				close(releaseTx1)
			}

			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("executor run failed: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for executor completion")
			}

			gotWorkers := recorder.validateWorkers[1]
			if len(gotWorkers) != 1 {
				t.Fatalf("expected exactly one tx1 validation, got %v", gotWorkers)
			}
			outcomes = append(outcomes, outcome{
				validateWorker: gotWorkers[0],
				events:         append([]string(nil), recorder.events...),
			})
		})
	}

	if len(outcomes) != 2 {
		t.Fatalf("expected two outcomes, got %d", len(outcomes))
	}
	if outcomes[0].validateWorker != outcomes[1].validateWorker {
		t.Fatalf(
			"tx1 validation owner changed based only on peer execution completion timing: before=%d events=%v after=%d events=%v",
			outcomes[0].validateWorker,
			outcomes[0].events,
			outcomes[1].validateWorker,
			outcomes[1].events,
		)
	}
}

func TestDeterministicExecutorSameWorkerSameGasStillAdvancesValidationChain(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(3, recorder)
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		if parsed.(int) != txIndex {
			return nil, fmt.Errorf("parsed tx mismatch")
		}
		recorder.mu.Lock()
		recorder.execCalls[txIndex]++
		recorder.execWorkers[txIndex] = append(recorder.execWorkers[txIndex], workerID)
		recorder.execEndGas[txIndex] = append(recorder.execEndGas[txIndex], evm.TopLevelGasConsumed())
		recorder.events = append(recorder.events, fmt.Sprintf("exec:%d:w%d", txIndex, workerID))
		recorder.mu.Unlock()
		return &ExecutionResult{GasUsed: 0}, nil
	}

	ex, err := newDeterministicTestExecutor(Config{Workers: 1}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}

	for txIndex := 0; txIndex < 3; txIndex++ {
		got := recorder.validateWorkers[txIndex]
		if len(got) != 1 || got[0] != 0 {
			t.Fatalf("expected single worker to validate tx %d at same gas, got %v", txIndex, got)
		}
	}
}

func TestDeterministicExecutorReexecUsesFreshSnapshot(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{1: true})
	tx1Executed := make(chan struct{})
	releaseTx0 := make(chan struct{})
	var once sync.Once

	runtimeCfg := newTestRuntime(2, recorder)
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		if txIndex == 0 {
			bumpTopLevelGasConsumed(evm, 3000)
			<-releaseTx0
		} else {
			bumpTopLevelGasConsumed(evm, uint64(1000*(txIndex+1)))
		}
		recorder.mu.Lock()
		recorder.execCalls[txIndex]++
		recorder.execWorkers[txIndex] = append(recorder.execWorkers[txIndex], workerID)
		recorder.execEndGas[txIndex] = append(recorder.execEndGas[txIndex], evm.TopLevelGasConsumed())
		recorder.events = append(recorder.events, fmt.Sprintf("exec:%d:w%d", txIndex, workerID))
		recorder.mu.Unlock()
		if txIndex == 1 {
			once.Do(func() { close(tx1Executed) })
		}
		return &ExecutionResult{GasUsed: uint64(txIndex + 1)}, nil
	}

	ex, err := newDeterministicTestExecutor(Config{Workers: 2}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := ex.Run(context.Background())
		done <- err
	}()

	select {
	case <-tx1Executed:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for tx1 execution")
	}
	close(releaseTx0)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("executor run failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for executor completion")
	}

	got := recorder.executionSnapshots[1]
	if len(got) != 2 {
		t.Fatalf("expected tx1 to have two execution snapshots, got %v", got)
	}
	if got[0] != startVersionForWorkerGas(0) {
		t.Fatalf("unexpected first snapshot for tx1: got %d want %d", got[0], startVersionForWorkerGas(0))
	}
	if want := versionGas(recorder.commitVersions[0][0]) + 1; versionGas(got[1]) != want {
		t.Fatalf("unexpected reexecution snapshot gas: got %d want %d", versionGas(got[1]), want)
	}
	if recorder.execCalls[1] != 2 {
		t.Fatalf("expected tx1 to execute twice, got %d", recorder.execCalls[1])
	}
	gotValidate := recorder.validationSnapshots[1]
	if len(gotValidate) != 1 {
		t.Fatalf("expected tx1 to have one validation snapshot before reexecution, got %v", gotValidate)
	}
	if gotValidate[0] == got[0] {
		t.Fatalf("expected first validation snapshot to differ from first execution snapshot, got %d", gotValidate[0])
	}
	if gotCommit := recorder.commitVersions[1]; len(gotCommit) != 1 || versionGas(gotCommit[0]) != recorder.execEndGas[1][1] || versionIndex(gotCommit[0]) != 2 {
		t.Fatalf("unexpected commit version for tx1: got %v", gotCommit)
	}
	if gotValidate[0] == recorder.commitVersions[1][0] {
		t.Fatalf("expected commit version to refresh after reexecution, got stale version %d", gotValidate[0])
	}
}

func TestDeterministicExecutorCommitVersionsUniqueAtSameGas(t *testing.T) {
	const txCount = 4
	recorder := newRuntimeRecorder(map[int]bool{})

	runtimeCfg := newTestRuntime(txCount, recorder)
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		recorder.mu.Lock()
		recorder.execCalls[txIndex]++
		recorder.execWorkers[txIndex] = append(recorder.execWorkers[txIndex], workerID)
		recorder.execEndGas[txIndex] = append(recorder.execEndGas[txIndex], evm.TopLevelGasConsumed())
		recorder.events = append(recorder.events, fmt.Sprintf("exec:%d:w%d", txIndex, workerID))
		recorder.mu.Unlock()
		return &ExecutionResult{GasUsed: 0}, nil
	}

	ex, err := newDeterministicTestExecutor(Config{Workers: 1}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}

	for i := 0; i < txCount; i++ {
		cv := recorder.commitVersions[i]
		if len(cv) != 1 {
			t.Fatalf("tx %d: expected 1 commit version, got %v", i, cv)
		}
		wantGas := recorder.execEndGas[i][0]
		if versionGas(cv[0]) != wantGas {
			t.Fatalf("tx %d: expected gas=%d, got gas=%d", i, wantGas, versionGas(cv[0]))
		}
		wantIndex := uint64(i + 1)
		if versionIndex(cv[0]) != wantIndex {
			t.Fatalf("tx %d: expected version index %d, got %d", i, wantIndex, versionIndex(cv[0]))
		}
		if i > 0 {
			prev := recorder.commitVersions[i-1][0]
			if parallel.ObjectVersion(cv[0]) <= parallel.ObjectVersion(prev) {
				t.Fatalf("tx %d commit version %d not greater than tx %d commit version %d", i, cv[0], i-1, prev)
			}
		}
	}
}

func TestDeterministicExecutorCommitVersionStaysMonotonicAfterEarlierValidationStarts(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	tx0ValidationStarted := make(chan struct{})
	var validateOnce sync.Once
	recorder.validateHook = func(txIndex int, workerID int) {
		if txIndex == 0 && workerID == 0 {
			validateOnce.Do(func() { close(tx0ValidationStarted) })
		}
	}

	runtimeCfg := newTestRuntime(2, recorder)
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		if parsed.(int) != txIndex {
			return nil, fmt.Errorf("parsed tx mismatch")
		}
		switch txIndex {
		case 0:
			bumpTopLevelGasConsumed(evm, 3000)
		case 1:
			bumpTopLevelGasConsumed(evm, 2000)
			<-tx0ValidationStarted
		}
		recorder.mu.Lock()
		recorder.execCalls[txIndex]++
		recorder.execWorkers[txIndex] = append(recorder.execWorkers[txIndex], workerID)
		recorder.execEndGas[txIndex] = append(recorder.execEndGas[txIndex], evm.TopLevelGasConsumed())
		recorder.events = append(recorder.events, fmt.Sprintf("exec:%d:w%d", txIndex, workerID))
		recorder.mu.Unlock()
		return &ExecutionResult{GasUsed: 1}, nil
	}

	ex, err := newDeterministicTestExecutor(Config{Workers: 2}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}

	tx0Version := recorder.commitVersions[0]
	tx1Version := recorder.commitVersions[1]
	if len(tx0Version) != 1 || len(tx1Version) != 1 {
		t.Fatalf("unexpected commit versions: tx0=%v tx1=%v", tx0Version, tx1Version)
	}
	if tx1Version[0] <= tx0Version[0] {
		t.Fatalf("expected later canonical commit to stay monotonic under current fix: tx0=%d tx1=%d", tx0Version[0], tx1Version[0])
	}
}

func TestDeterministicExecutorEarlierValidationStartDoesNotTransferLaterCommitOwnership(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	tx0ValidationStarted := make(chan struct{})
	var validateOnce sync.Once
	recorder.validateHook = func(txIndex int, workerID int) {
		if txIndex == 0 && workerID == 0 {
			validateOnce.Do(func() { close(tx0ValidationStarted) })
		}
	}

	runtimeCfg := newTestRuntime(2, recorder)
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		if parsed.(int) != txIndex {
			return nil, fmt.Errorf("parsed tx mismatch")
		}
		switch txIndex {
		case 0:
			bumpTopLevelGasConsumed(evm, 3000)
		case 1:
			bumpTopLevelGasConsumed(evm, 2000)
			<-tx0ValidationStarted
		}
		recorder.mu.Lock()
		recorder.execCalls[txIndex]++
		recorder.execWorkers[txIndex] = append(recorder.execWorkers[txIndex], workerID)
		recorder.execEndGas[txIndex] = append(recorder.execEndGas[txIndex], evm.TopLevelGasConsumed())
		recorder.events = append(recorder.events, fmt.Sprintf("exec:%d:w%d", txIndex, workerID))
		recorder.mu.Unlock()
		return &ExecutionResult{GasUsed: 1}, nil
	}
	ex, err := newDeterministicTestExecutor(Config{Workers: 2}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}

	if got := recorder.commitWorkers[0]; len(got) != 1 || got[0] != 0 {
		t.Fatalf("expected tx0 to commit on worker 0, got %v", got)
	}
	if got := recorder.commitWorkers[1]; len(got) != 1 || got[0] != 0 {
		t.Fatalf("expected tx1 commit ownership to stay with worker 0 after tx0 validation started first, got %v", got)
	}
}

func TestDeterministicExecutorSampleStartVersionUsesStrictWorkerGasCutoff(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(1, recorder)
	core, err := newSharedTestExecutorCore(runtimeCfg, 1)
	if err != nil {
		t.Fatalf("new executor core: %v", err)
	}
	bumpTopLevelGasConsumed(core.evmByWorker[0], 100)

	workerGas, err := core.workerGasConsumed(0)
	if err != nil {
		t.Fatalf("workerGasConsumed: %v", err)
	}
	sv := startVersionForWorkerGas(workerGas)
	got := versionGas(sv)
	if got != 100 {
		t.Fatalf("startVersion gas: got %d, want 100", got)
	}
	if versionIndex(sv) != 0 {
		t.Fatalf("startVersion index: got %d, want 0", versionIndex(sv))
	}

	bumpTopLevelGasConsumed(core.evmByWorker[0], 6000)
	workerGas, err = core.workerGasConsumed(0)
	if err != nil {
		t.Fatalf("workerGasConsumed: %v", err)
	}
	sv = startVersionForWorkerGas(workerGas)
	got = versionGas(sv)
	if got != 6100 {
		t.Fatalf("startVersion gas: got %d, want 6100", got)
	}
}

func TestDeterministicExecutorIgnoresDoneWorkersForScheduling(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(1, recorder)
	core, err := newSharedTestExecutorCore(runtimeCfg, 2)
	if err != nil {
		t.Fatalf("new executor core: %v", err)
	}
	ex := &DeterministicExecutor{
		core:       core,
		txMeta:     make([]slotMeta, 1),
		txExecData: make([]slotData, 1),
	}
	workerDone := make([]atomic.Bool, 2)

	bumpTopLevelGasConsumed(core.evmByWorker[0], 100)
	bumpTopLevelGasConsumed(core.evmByWorker[1], 200)

	canSchedule, err := ex.isLeastGasWorker(1, 200, workerDone)
	if err != nil {
		t.Fatalf("isLeastGasWorker: %v", err)
	}
	if canSchedule {
		t.Fatal("expected worker 1 to be blocked by lower-gas active worker 0")
	}

	workerDone[0].Store(true)
	canSchedule, err = ex.isLeastGasWorker(1, 200, workerDone)
	if err != nil {
		t.Fatalf("isLeastGasWorker after done: %v", err)
	}
	if !canSchedule {
		t.Fatal("expected worker 1 to ignore done worker 0 and become schedulable")
	}
}

func TestDeterministicExecutorAcquireNextTaskReturnsNoneWhenExecQueueExhausted(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(1, recorder)
	core, err := newSharedTestExecutorCore(runtimeCfg, 1)
	if err != nil {
		t.Fatalf("new executor core: %v", err)
	}
	ex := &DeterministicExecutor{
		core:       core,
		txMeta:     make([]slotMeta, 1),
		txExecData: make([]slotData, 1),
	}

	var stop atomic.Bool
	var nextExecToIssue atomic.Uint64
	nextExecToIssue.Store(uint64(core.txCount()))
	workerDone := make([]atomic.Bool, 1)

	claim, err := ex.acquireNextTask(context.Background(), 0, deterministicTaskNone, -1, &stop, &nextExecToIssue, workerDone)
	if err != nil {
		t.Fatalf("acquireNextTask: %v", err)
	}
	if claim.task != deterministicTaskNone {
		t.Fatalf("expected no task after exec queue exhaustion, got %#v", claim)
	}
}

func TestDeterministicExecutorAcquireNextTaskStillClaimsValidationWhenExecQueueExhausted(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(1, recorder)
	core, err := newSharedTestExecutorCore(runtimeCfg, 1)
	if err != nil {
		t.Fatalf("new executor core: %v", err)
	}
	execData := &txExecutionData{}
	ex := &DeterministicExecutor{
		core:       core,
		txMeta:     make([]slotMeta, 1),
		txExecData: make([]slotData, 1),
	}
	ex.txMeta[0].execCompletionPos.Store(workerPositionForGas(0, 0))
	ex.txMeta[0].state.Store(slotReady)
	ex.txExecData[0].data.Store(execData)

	var stop atomic.Bool
	var nextExecToIssue atomic.Uint64
	nextExecToIssue.Store(uint64(core.txCount()))
	workerDone := make([]atomic.Bool, 1)

	claim, err := ex.acquireNextTask(context.Background(), 0, deterministicTaskExecute, 0, &stop, &nextExecToIssue, workerDone)
	if err != nil {
		t.Fatalf("acquireNextTask: %v", err)
	}
	if claim.task != deterministicTaskValidate {
		t.Fatalf("expected validation claim after exec queue exhaustion, got %#v", claim)
	}
	if claim.txIndex != 0 {
		t.Fatalf("unexpected validation claim: %#v", claim)
	}
}

func TestDeterministicExecutorPerWorkerGasDoesNotBreakReceiptCumulativeGas(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := newDeterministicTestExecutor(Config{Workers: 2}, newTestRuntime(3, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	result, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("executor run failed: %v", err)
	}

	workersSeen := make(map[int]struct{})
	for txIndex := 0; txIndex < 3; txIndex++ {
		workers := recorder.execWorkers[txIndex]
		if len(workers) != 1 {
			t.Fatalf("expected exactly one execution worker for tx %d, got %v", txIndex, workers)
		}
		workersSeen[workers[0]] = struct{}{}
	}
	if len(workersSeen) < 2 {
		t.Fatalf("expected deterministic run to span multiple workers, got worker assignments %v", recorder.execWorkers)
	}

	want := []uint64{1, 3, 6}
	for i, receipt := range result.Receipts {
		if receipt == nil {
			t.Fatalf("missing receipt for tx %d", i)
		}
		if receipt.CumulativeGasUsed != want[i] {
			t.Fatalf("tx %d cumulative gas mismatch: got %d want %d", i, receipt.CumulativeGasUsed, want[i])
		}
	}
}

func TestDeterministicExecutorContextCancellation(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	blocked := make(chan struct{})

	runtimeCfg := newTestRuntime(4, recorder)
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		bumpTopLevelGasConsumed(evm, uint64(1000*(txIndex+1)))
		recorder.mu.Lock()
		recorder.execCalls[txIndex]++
		recorder.mu.Unlock()
		if txIndex == 0 {
			<-blocked
		}
		return &ExecutionResult{GasUsed: 1}, nil
	}

	ex, err := newDeterministicTestExecutor(Config{Workers: 2}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := ex.Run(ctx)
		done <- err
	}()

	cancel()
	close(blocked)

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected error after context cancellation, got nil")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Run to exit after cancellation")
	}
}

// requireGasLimitReachedAt fails the test unless err reports that transaction
// index does not fit the budget.
func requireGasLimitReachedAt(t *testing.T, err error, index int) {
	t.Helper()
	var indexed *TxIndexedError
	if !errors.As(err, &indexed) || indexed.Index != index || indexed.Err == nil || indexed.Err.Error() != "gas limit reached" {
		t.Fatalf("expected gas limit reached at tx %d, got %v", index, err)
	}
}

// TestDeterministicExecutorChecksFitBeforeExecution pins the per-worker fit
// check: a worker claims a transaction only if its declared gas limit, plus
// the intrinsic gas executeTx charges first, fits the worker's remaining
// budget, and a transaction that does not fit aborts the block before it
// executes.
func TestDeterministicExecutorChecksFitBeforeExecution(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(2, recorder)
	// Tx 0 fits: 21,000 + TxGas <= 50,000. Its execution advances the worker
	// by TxGas plus the test runtime's 1,000 and its commit by 1, which
	// leaves 27,999 gas, too little for tx 1.
	runtimeCfg.BlockGasLimit = 50_000
	ex, err := newDeterministicTestExecutor(Config{Workers: 1}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	_, err = ex.Run(context.Background())
	requireGasLimitReachedAt(t, err, 1)
	if got := recorder.execCalls[0]; got != 1 {
		t.Fatalf("tx 0 executed %d times, want 1", got)
	}
	if got := recorder.execCalls[1]; got != 0 {
		t.Fatalf("tx 1 executed %d times, want 0: the fit check must precede execution", got)
	}
}

// TestDeterministicExecutorChecksFitBeforeReexecution pins the same check for
// a validation task that must reexecute its transaction: the reexecution runs
// on the validating worker, so it must fit that worker's remaining budget.
func TestDeterministicExecutorChecksFitBeforeReexecution(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{0: true})
	runtimeCfg := newTestRuntime(1, recorder)
	// The execution of tx 0 leaves 28,000 gas, too little for a reexecution.
	runtimeCfg.BlockGasLimit = 50_000
	ex, err := newDeterministicTestExecutor(Config{Workers: 1}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	_, err = ex.Run(context.Background())
	requireGasLimitReachedAt(t, err, 0)
	if got := recorder.execCalls[0]; got != 1 {
		t.Fatalf("tx 0 executed %d times, want 1: the fit check must precede reexecution", got)
	}
}
