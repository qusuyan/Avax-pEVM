package blockexecutor

import (
	"context"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	ethparams "github.com/ava-labs/libevm/params"
)

// TestSchedulerGasAlignmentKnobOffMatchesReceiptGasAndValidationIsOne verifies
// the documented default behavior of vm.AlignSchedulerGasWithExecutionTime:
//
//   - When the knob is off (the default), the scheduler-clock delta during
//     transaction execution equals the receipt's GasUsed. executeTx pre-charges
//     the minimum intrinsic gas (ethparams.TxGas) and the rest is contributed
//     by the actual EVM run; total per-tx execution gas thus equals what the
//     receipt reports as gasUsed.
//   - When the knob is off, the validation+commit phase contributes a constant
//     1 to the worker's scheduler clock (the placeholder added unconditionally
//     in commitTx). The state-access pricer's per-read/per-write charges stay
//     dormant because vm.AlignSchedulerGasWithExecutionTime gates them.
//
// If this test ever fails, either the knob's default flipped or one of the
// gated charge paths leaked into the non-aligned execution.
func TestSchedulerGasAlignmentKnobOffMatchesReceiptGasAndValidationIsOne(t *testing.T) {
	if vm.AlignSchedulerGasWithExecutionTime {
		t.Fatalf("vm.AlignSchedulerGasWithExecutionTime must be false by default; got true")
	}

	const receiptGasUsed = uint64(50_000)

	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(1, recorder)
	runtimeCfg.Txs[0] = types.NewTx(&types.LegacyTx{Nonce: 0, Gas: 100_000})
	// Replace ExecuteTx so the worker EVM's top-level gas counter advances by
	// (receiptGasUsed - TxGas). Combined with the TxGas pre-charge done inside
	// executeTx (when the alignment knob is off), the total scheduler delta
	// across the execution phase is exactly receiptGasUsed — i.e. matches the
	// receipt's GasUsed reported below.
	runtimeCfg.ExecuteTx = func(_ context.Context, _ int, txIndex int, parsed any, _ parallel.TxnState, evm *vm.EVM, _ uint64) (*ExecutionResult, error) {
		bumpTopLevelGasConsumed(evm, receiptGasUsed-ethparams.TxGas)
		return &ExecutionResult{GasUsed: receiptGasUsed}, nil
	}

	core, err := newSharedTestExecutorCore(runtimeCfg, 1)
	if err != nil {
		t.Fatalf("new executor core: %v", err)
	}

	workerCtx := WithWorkerID(context.Background(), 0)
	beforeExec, err := core.workerGasConsumed(0)
	if err != nil {
		t.Fatalf("worker gas before exec: %v", err)
	}

	txData, err := core.executeTx(workerCtx, 0, 0, parallel.ERROR_VERSION)
	if err != nil {
		t.Fatalf("executeTx: %v", err)
	}
	defer core.releaseExecutionData(txData)

	afterExec, err := core.workerGasConsumed(0)
	if err != nil {
		t.Fatalf("worker gas after exec: %v", err)
	}
	if got, want := afterExec-beforeExec, receiptGasUsed; got != want {
		t.Fatalf("execution scheduler gas mismatch: got %d want %d (must equal receipt.GasUsed)", got, want)
	}
	if got, want := txData.exec.GasUsed, receiptGasUsed; got != want {
		t.Fatalf("ExecutionResult.GasUsed mismatch: got %d want %d", got, want)
	}

	valid, err := core.validateTx(workerCtx, 0, txData, 0, parallel.ObjectVersion(1))
	if err != nil {
		t.Fatalf("validateTx: %v", err)
	}
	if !valid {
		t.Fatalf("expected validation to succeed against stub block state")
	}

	if _, err := core.commitTx(0, txData, 1, 0); err != nil {
		t.Fatalf("commitTx: %v", err)
	}

	afterCommit, err := core.workerGasConsumed(0)
	if err != nil {
		t.Fatalf("worker gas after commit: %v", err)
	}
	if got, want := afterCommit-afterExec, uint64(1); got != want {
		t.Fatalf("validation+commit scheduler gas mismatch: got %d want %d", got, want)
	}
}
