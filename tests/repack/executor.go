package repack

import (
	"fmt"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/repackflags"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/crypto"
	ethparams "github.com/ava-labs/libevm/params"
)

type Executor struct {
	bc *core.BlockChain
}

// NewExecutor creates a speculative transaction executor on top of the given blockchain config.
func NewExecutor(bc *core.BlockChain) *Executor {
	return &Executor{bc: bc}
}

// ObserveCandidate executes a source transaction against the current repacked block state.
func (e *Executor) ObserveCandidate(
	header *types.Header,
	evm *vm.EVM,
	blockState parallel.BlockState,
	usedGas uint64,
	tx *types.Transaction,
	batchID uint64,
	sequence uint64,
	txIndex int,
) (Candidate, error) {
	if header == nil {
		return Candidate{}, fmt.Errorf("nil header")
	}
	if evm == nil {
		return Candidate{}, fmt.Errorf("nil evm")
	}
	if blockState == nil {
		return Candidate{}, fmt.Errorf("nil block state")
	}
	if tx == nil {
		return Candidate{}, fmt.Errorf("nil tx at sequence %d", sequence)
	}

	signer := types.MakeSigner(e.bc.Config(), header.Number, header.Time)
	sender, err := types.Sender(signer, tx)
	if err != nil {
		return Candidate{}, fmt.Errorf("recover sender for tx %s: %w", tx.Hash(), err)
	}
	txState := parallel.NewDeltaTxnState(blockState, tx.Hash(), int(sequence), 0, parallel.ERROR_VERSION)
	preStipendCount := evm.ValueTransferCallStipendCount()
	preDeferredGas := evm.DeferredTopLevelGas()
	// Time the isolated execution: an executor-independent per-tx cost used as the
	// weight for the time-weighted longest dependency chain.
	execStart := time.Now()
	receipt, err := e.execute(uint(txIndex), evm, header, txState, usedGas, tx, signer)
	execNanos := time.Since(execStart).Nanoseconds()
	if err != nil {
		return Candidate{}, fmt.Errorf("execute tx %s for metadata: %w", tx.Hash(), err)
	}
	// Metadata.GasUsed is the *scheduler* gas, not the consensus receipt
	// GasUsed. Each value-transferring CALL/CALLCODE hands its child the
	// EIP-150 CallStipend (params.CallStipend = 2300) of "free" gas which the
	// parent never pays for; that gas still flows through the EVM's
	// TopLevelGasConsumed counter via the child's UseGas. The schedule must
	// reserve room for the *maximum* possible inflation so the executor never
	// finds itself ahead of the scheduled gas position — leftover (unused)
	// stipend gas is later refunded into perWorkerGasAdmission at commit.
	stipendCount := evm.ValueTransferCallStipendCount() - preStipendCount
	schedulerGas := receipt.GasUsed + ethparams.CallStipend*stipendCount
	// Of that, the gas that the deterministic executors defer (the intrinsic,
	// SSTORE, LOG and code deposit gas beyond what they put on the clock; see
	// vm.EVM.SplitGasCost) does not advance a worker's clock; it counts
	// against the worker's limit instead. The EVM measures it only if it
	// splits gas cost itself (see packedBlockBuilder.beginBlock); otherwise
	// this is zero and the schedule is laid out as for a clock that counts all
	// gas in full.
	deferredGas := evm.DeferredTopLevelGas() - preDeferredGas
	writes, commWrites := accessSetsFromWriteSet(txState.WriteSet())
	return Candidate{
		Tx:       tx,
		Metadata: TxMetadata{GasUsed: schedulerGas, DeferredGas: deferredGas, ReadSet: accessSetFromReadSet(txState.ReadSet()), WriteSet: writes, CommWriteSet: commWrites, ExecNanos: execNanos},
		BatchID:  batchID,
		Sequence: sequence,
		Sender:   sender,
		txState:  txState,
		receipt:  receipt,
	}, nil
}

func (e *Executor) execute(
	tid uint,
	evm *vm.EVM,
	header *types.Header,
	txState parallel.TxnState,
	usedGas uint64,
	tx *types.Transaction,
	signer types.Signer,
) (*types.Receipt, error) {
	msg, err := core.TransactionToMessage(tx, signer, header.BaseFee)
	if err != nil {
		return nil, err
	}
	evm.Reset(core.NewEVMTxContext(msg), txState)
	gp := new(core.GasPool).AddGas(tx.Gas())

	previousSkipRepackAccountChecks := repackflags.SkipRepackAccountChecks
	repackflags.SkipRepackAccountChecks = true
	defer func() {
		repackflags.SkipRepackAccountChecks = previousSkipRepackAccountChecks
	}()
	result, err := core.ApplyMessage(evm, msg, gp)
	if err != nil {
		return nil, err
	}

	cumulativeGasUsed := usedGas + result.UsedGas
	receipt := &types.Receipt{Type: tx.Type(), CumulativeGasUsed: cumulativeGasUsed}
	if result.Failed() {
		receipt.Status = types.ReceiptStatusFailed
	} else {
		receipt.Status = types.ReceiptStatusSuccessful
	}
	receipt.TxHash = tx.Hash()
	receipt.GasUsed = result.UsedGas

	if tx.Type() == types.BlobTxType {
		receipt.BlobGasUsed = uint64(len(tx.BlobHashes()) * ethparams.BlobTxBlobGasPerBlob)
		receipt.BlobGasPrice = evm.Context.BlobBaseFee
	}
	if msg.To == nil {
		receipt.ContractAddress = crypto.CreateAddress(evm.TxContext.Origin, tx.Nonce())
	}
	receipt.Logs = txState.GetLogs(tx.Hash(), header.Number.Uint64(), header.Hash())
	receipt.Bloom = types.CreateBloom(types.Receipts{receipt})
	receipt.BlockHash = header.Hash()
	receipt.BlockNumber = header.Number
	receipt.TransactionIndex = tid
	return receipt, nil
}

func accessSetFromReadSet(readSet *parallel.TxReadSet) AccessSet {
	out := make(AccessSet)
	if readSet == nil {
		return out
	}
	readSet.Range(func(addr common.Address, reads parallel.AccountReadSet) bool {
		// Synthesize an exists read for every touched address even when the
		// EVM opcode path didn't explicitly call Exist (e.g. EXTCODESIZE /
		// EXTCODECOPY go straight to GetCode / GetCodeSize). Without this,
		// the policy misses the R-vs-W edge against a prior lifecycle write
		// — Read/Validate tag those follow-on field reads with the writer's
		// createVersion, which then trips the OCC mismatch at validate time
		// and forces a re-execution.
		exists := false
		if _, ok := reads.ExistsVersion(); ok {
			exists = true
		}
		reads.Range(func(key parallel.AccountFieldKey, _ parallel.VersionedValue) bool {
			out[objectAccessKey(addr, key)] = struct{}{}
			exists = true
			return true
		})
		if exists {
			out[existsAccessKey(addr)] = struct{}{}
		}
		return true
	})
	return out
}

// accessSetsFromWriteSet splits a tx's writes into non-commutative writes and
// commutative balance-delta writes. A balance field written via BalanceWriteDelta
// (the increment/decrement reward and value-transfer path) commutes with other
// deltas to the same balance, so it must not generate a WAW conflict against
// them; it goes into commWrites. Everything else — absolute balance sets, nonce,
// code, storage, and the exists/lifecycle marker — goes into writes.
func accessSetsFromWriteSet(writeSet *parallel.TxWriteSet) (writes, commWrites AccessSet) {
	writes = make(AccessSet)
	commWrites = make(AccessSet)
	if writeSet == nil {
		return writes, commWrites
	}
	writeSet.Range(func(addr common.Address, ws *parallel.AccountWriteSet) {
		if _, ok := writeSet.Lifecycle(addr); ok {
			writes[existsAccessKey(addr)] = struct{}{}
		}
		ws.Range(func(key parallel.AccountFieldKey, value *parallel.StateObjectValue) bool {
			k := objectAccessKey(addr, key)
			if key.Kind == parallel.StateObjectBalance {
				if bw, ok := value.BalanceWrite(); ok && bw.Kind == parallel.BalanceWriteDelta {
					commWrites[k] = struct{}{}
					return true
				}
			}
			writes[k] = struct{}{}
			return true
		})
	})
	return writes, commWrites
}

func existsAccessKey(addr common.Address) string {
	return "exists:" + addr.Hex()
}

func objectAccessKey(addr common.Address, key parallel.AccountFieldKey) string {
	if key.Kind == parallel.StateObjectStorage {
		return fmt.Sprintf("object:%s:%d:%s", addr.Hex(), key.Kind, key.Slot.Hex())
	}
	return fmt.Sprintf("object:%s:%d", addr.Hex(), key.Kind)
}
