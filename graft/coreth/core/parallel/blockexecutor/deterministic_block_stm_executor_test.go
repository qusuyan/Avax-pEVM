package blockexecutor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	coreparams "github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/libevm/stateconf"
	"github.com/ava-labs/libevm/triedb"
	"github.com/holiman/uint256"
)

// ============================ scheduler unit tests ============================

func TestDetSchedulerSlotPacking(t *testing.T) {
	word := packDetSlot(detStatusReadyA, 7, 123_456)
	status, inc, stamp := unpackDetSlot(word)
	if status != detStatusReadyA || inc != 7 || stamp != 123_456 {
		t.Fatalf("roundtrip got (%d, %d, %d)", status, inc, stamp)
	}
	if s, i, g := unpackDetSlot(0); s != detStatusReady || i != 0 || g != 0 {
		t.Fatalf("zero word must be the fresh Ready state, got (%d, %d, %d)", s, i, g)
	}
}

func TestDetSchedulerEffectiveStatus(t *testing.T) {
	s := newDetBlockSTMScheduler(4)

	// Fresh: always Ready.
	if st, _ := s.effectiveStatusAt(0, 0); st != detStatusReady {
		t.Fatalf("fresh status %d", st)
	}
	// Executed visible vs invisible.
	s.entries[1].slot.Store(packDetSlot(detStatusExecuted, 3, 100))
	if st, inc := s.effectiveStatusAt(101, 1); st != detStatusExecuted || inc != 3 {
		t.Fatalf("visible Executed got (%d,%d)", st, inc)
	}
	if st, _ := s.effectiveStatusAt(100, 1); st != detStatusExecuting {
		t.Fatalf("invisible Executed must read Executing, got %d", st)
	}
	// ReadyA invisible reconstructs to Executed at the previous incarnation.
	s.entries[2].slot.Store(packDetSlot(detStatusReadyA, 4, 200))
	if st, inc := s.effectiveStatusAt(150, 2); st != detStatusExecuted || inc != 3 {
		t.Fatalf("invisible ReadyA got (%d,%d), want Executed@3", st, inc)
	}
	if st, inc := s.effectiveStatusAt(201, 2); st != detStatusReadyA || inc != 4 {
		t.Fatalf("visible ReadyA got (%d,%d)", st, inc)
	}
	// Blocked and ReadyW are ineligible whether visible or not.
	s.entries[3].slot.Store(packDetSlot(detStatusReadyW, 2, 300))
	if st, _ := s.effectiveStatusAt(250, 3); st != detStatusBlocked {
		t.Fatalf("invisible ReadyW must read Blocked, got %d", st)
	}
	if st, _ := s.effectiveStatusAt(301, 3); st != detStatusReadyW {
		t.Fatalf("visible ReadyW got %d", st)
	}
}

func TestDetSchedulerClaimOrderAndPaperRule(t *testing.T) {
	s := newDetBlockSTMScheduler(3)
	afford := func(int) bool { return true }

	// Fresh claims issue in order.
	c := s.claim(0, afford)
	if c.kind != detClaimExecute || c.txIndex != 0 {
		t.Fatalf("claim 1 = %+v", c)
	}
	c = s.claim(10, afford)
	if c.kind != detClaimExecute || c.txIndex != 1 {
		t.Fatalf("claim 2 = %+v", c)
	}
	// tx0 publishes at stamp 50 -> its validation becomes claimable only for
	// cutoffs above 50, and validation is preferred over the fresh tx2.
	s.finishExecutionPublish(0, 0, 50, false)
	c = s.claim(40, afford)
	if c.kind != detClaimExecute || c.txIndex != 2 {
		t.Fatalf("publish above position must be invisible; claim = %+v", c)
	}
	// Give tx2 back (we only wanted to test invisibility of the rewind).
	// A fresh claim consumed tx2; publish it so the block can drain.
	s.finishExecutionPublish(2, 0, 45, false)
	c = s.claim(60, afford)
	if c.kind != detClaimValidate || c.txIndex != 0 || c.incarnation != 0 {
		t.Fatalf("validation must be preferred once visible; claim = %+v", c)
	}
	// tx2's validation candidate (2) is below execBase (3) -> claimable.
	c = s.claim(60, afford)
	if c.kind != detClaimValidate || c.txIndex != 2 {
		t.Fatalf("second validation claim = %+v", c)
	}
}

func TestDetSchedulerPaperRuleDefersValidationAboveFrontier(t *testing.T) {
	s := newDetBlockSTMScheduler(3)
	afford := func(int) bool { return true }

	c := s.claim(0, afford) // issue tx0
	if c.txIndex != 0 {
		t.Fatalf("claim = %+v", c)
	}
	s.finishExecutionPublish(0, 0, 5, false)
	// Validation of tx0 (candidate 0) is below execBase (1) -> preferred
	// over issuing tx1.
	c = s.claim(10, afford)
	if c.kind != detClaimValidate || c.txIndex != 0 {
		t.Fatalf("validation below frontier must win; claim = %+v", c)
	}
}

func TestDetSchedulerAdmissionFail(t *testing.T) {
	s := newDetBlockSTMScheduler(2)
	c := s.claim(0, func(txIndex int) bool { return txIndex != 0 })
	if c.kind != detClaimAdmissionFail || c.txIndex != 0 {
		t.Fatalf("claim = %+v", c)
	}
}

func TestDetSchedulerAbortAndReexecution(t *testing.T) {
	s := newDetBlockSTMScheduler(2)
	afford := func(int) bool { return true }

	if c := s.claim(0, afford); c.txIndex != 0 {
		t.Fatalf("claim = %+v", c)
	}
	if c := s.claim(10, afford); c.txIndex != 1 {
		t.Fatalf("claim = %+v", c)
	}
	s.finishExecutionPublish(0, 0, 30, false)
	s.finishExecutionPublish(1, 0, 35, false)

	// The validation of tx0 is claimed at 40 and fails; rev 8: the abort is
	// stamped at the strict cutoff, i.e. the claim position itself.
	if c := s.claim(40, afford); c.kind != detClaimValidate || c.txIndex != 0 {
		t.Fatalf("claim = %+v", c)
	}
	estimates := 0
	if !s.tryAbort(0, 0, 40, func() { estimates++ }) {
		t.Fatalf("abort must succeed")
	}
	if estimates != 1 {
		t.Fatalf("estimates appended %d times", estimates)
	}
	// A second abort of the same incarnation is a deterministic no-op.
	if s.tryAbort(0, 0, 45, func() { estimates++ }) {
		t.Fatalf("stale abort must fail")
	}
	if estimates != 1 {
		t.Fatalf("stale abort ran appendEstimates")
	}
	s.abortRewinds(0, 40)

	// Above the abort stamp the rewinds become visible: the sweep
	// revalidates tx1 past the estimates, then the re-execution of tx0 is
	// claimed at inc 1.
	if c := s.claim(41, afford); c.kind != detClaimValidate || c.txIndex != 1 {
		t.Fatalf("claim at 41 = %+v", c)
	}
	c := s.claim(50, afford)
	if c.kind != detClaimExecute || c.txIndex != 0 || c.incarnation != 1 {
		t.Fatalf("re-execution claim = %+v", c)
	}
}

// The dependency protocol must produce the same wake stamp whether the
// blocker's publish wall-happens before or after the dependent registers.
func TestDetSchedulerDependencyWakeStampBothOrders(t *testing.T) {
	// Order A: blocker publishes FIRST, dependent self-wakes via the log.
	sA := newDetBlockSTMScheduler(4)
	sA.entries[2].slot.Store(packDetSlot(detStatusExecuting, 0, 60))
	sA.finishExecutionPublish(0, 1, 70, false) // blocker publish S=70
	sA.blockOnDependency(2, 0, 60, 90)         // attempt cutoff 60, endGas 90
	stA, incA, stampA := unpackDetSlot(sA.entries[2].slot.Load())

	// Order B: dependent registers FIRST, blocker's publish wakes it.
	sB := newDetBlockSTMScheduler(4)
	sB.entries[2].slot.Store(packDetSlot(detStatusExecuting, 0, 60))
	sB.blockOnDependency(2, 0, 60, 90)
	if st, _, _ := unpackDetSlot(sB.entries[2].slot.Load()); st != detStatusBlocked {
		t.Fatalf("dependent must be Blocked after registration, got %d", st)
	}
	sB.finishExecutionPublish(0, 1, 70, false)
	stB, incB, stampB := unpackDetSlot(sB.entries[2].slot.Load())

	if stA != detStatusReadyW || stB != detStatusReadyW {
		t.Fatalf("both orders must end ReadyW, got %d / %d", stA, stB)
	}
	if stampA != stampB || incA != incB {
		t.Fatalf("wake stamps must match across orders: (%d,%d) vs (%d,%d)", incA, stampA, incB, stampB)
	}
	if stampA != 90 { // max(S=70, endGas=90)
		t.Fatalf("wake stamp %d, want max(publish, endGas) = 90", stampA)
	}

	// And with the publish stamp above endGas the max flips.
	sC := newDetBlockSTMScheduler(4)
	sC.entries[2].slot.Store(packDetSlot(detStatusExecuting, 0, 60))
	sC.finishExecutionPublish(0, 1, 120, false)
	sC.blockOnDependency(2, 0, 60, 90)
	if _, _, stamp := unpackDetSlot(sC.entries[2].slot.Load()); stamp != 120 {
		t.Fatalf("wake stamp %d, want 120", stamp)
	}
}

// The aborts-again race: the blocker publishes (S), aborts again, and moves
// on before the dependent looks. The publish log must still yield S, not the
// blocker's later state.
func TestDetSchedulerDependencyAbortsAgainRace(t *testing.T) {
	s := newDetBlockSTMScheduler(4)
	s.entries[3].slot.Store(packDetSlot(detStatusExecuting, 0, 50))

	s.finishExecutionPublish(1, 1, 80, false) // S = 80 (>= cutoff 50)
	if !s.tryAbort(1, 1, 95, func() {}) {     // blocker aborted again
		t.Fatalf("abort must succeed")
	}
	s.abortRewinds(1, 95)
	s.finishExecutionPublish(1, 2, 130, false) // and re-published

	s.blockOnDependency(3, 1, 50, 90)
	_, _, stamp := unpackDetSlot(s.entries[3].slot.Load())
	// First publish at or above the cutoff 50 is 80; wake = max(80, 90) = 90.
	if stamp != 90 {
		t.Fatalf("wake stamp %d, want 90 (first publish >= cutoff, not the latest)", stamp)
	}
}

func TestDetSchedulerDrained(t *testing.T) {
	s := newDetBlockSTMScheduler(2)
	afford := func(int) bool { return true }

	// Publish stamps sit above the next claim position so both fresh
	// executions are issued before any validation becomes visible.
	if c := s.claim(0, afford); c.kind != detClaimExecute || c.txIndex != 0 {
		t.Fatalf("claim tx0 = %+v", c)
	}
	s.finishExecutionPublish(0, 0, 50, false)
	if c := s.claim(10, afford); c.kind != detClaimExecute || c.txIndex != 1 {
		t.Fatalf("claim tx1 = %+v", c)
	}
	s.finishExecutionPublish(1, 0, 60, false)
	// Validations pending: not drained.
	c := s.claim(100, afford)
	if c.kind != detClaimValidate {
		t.Fatalf("claim = %+v", c)
	}
	c = s.claim(100, afford)
	if c.kind != detClaimValidate {
		t.Fatalf("claim = %+v", c)
	}
	c = s.claim(100, afford)
	if c.kind != detClaimNone || !c.drained {
		t.Fatalf("after all validations the scheduler must be drained; claim = %+v", c)
	}
}

// ============================ executor test harness ============================

type detExecRecorder struct {
	mu            sync.Mutex
	execCalls     map[int]int
	execWorkers   map[int][]int
	snapshotGas   map[int][]uint64
	snapshotTx    map[int][]int
	execHook      func(ctx context.Context, txIndex int) error
	perTxGasBump  uint64
	perTxExecErr  map[int]error
	perTxFailFlag map[int]bool
}

func newDetExecRecorder() *detExecRecorder {
	return &detExecRecorder{
		execCalls:   make(map[int]int),
		execWorkers: make(map[int][]int),
		snapshotGas: make(map[int][]uint64),
		snapshotTx:  make(map[int][]int),
	}
}

// detRecordingTxnState embeds the CONCRETE BaseTxnState so the executor's
// blockSTMTxAccessor assertion sees the promoted ReadSet/WriteSet/... methods.
type detRecordingTxnState struct {
	*parallel.BaseTxnState
	rec *detExecRecorder
}

func (s *detRecordingTxnState) Reset(base parallel.BlockState, txHash common.Hash, txIndex int, workerID int, snapshotVersion parallel.ObjectVersion) {
	s.BaseTxnState.Reset(base, txHash, txIndex, workerID, snapshotVersion)
	if base == nil {
		return
	}
	s.rec.mu.Lock()
	s.rec.snapshotGas[txIndex] = append(s.rec.snapshotGas[txIndex], uint64(snapshotVersion)>>16)
	s.rec.snapshotTx[txIndex] = append(s.rec.snapshotTx[txIndex], int(uint64(snapshotVersion)&0xffff)-1)
	s.rec.mu.Unlock()
}

type detTestBlock struct {
	txCount       int
	blockGasLimit uint64
	seed          func(*state.StateDB)
	// apply runs the tx body against the txState and returns GasUsed.
	apply func(txIndex int, txState parallel.TxnState) uint64
	// applyWithAttempt, when set, replaces apply and additionally receives
	// the 1-based attempt number, controlling per-attempt results (used to
	// exercise speculative-error retries and failed receipts).
	applyWithAttempt func(txIndex, attempt int, txState parallel.TxnState) (gasUsed uint64, execErr error, failed bool)
	// applyWithRemaining, when set, takes precedence and additionally
	// receives the gas pool handed to ExecuteTx (used to exercise the
	// pool-starvation backstop).
	applyWithRemaining func(txIndex, attempt int, txState parallel.TxnState, remainingGas uint64) (gasUsed uint64, execErr error, failed bool)
	delta              bool // use the Delta txn state factory
	gas                uint64
}

func newDetTestStateDB(t *testing.T, seed func(*state.StateDB)) *state.StateDB {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	seedState, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("new seed state: %v", err)
	}
	if seed != nil {
		seed(seedState)
	}
	root, err := seedState.Commit(0, true)
	if err != nil {
		t.Fatalf("commit seed: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("commit trie: %v", err)
	}
	statedb, err := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("reopen state: %v", err)
	}
	return statedb
}

func (b *detTestBlock) txs() types.Transactions {
	gas := b.gas
	if gas == 0 {
		gas = 21_000
	}
	txs := make(types.Transactions, b.txCount)
	for i := range txs {
		txs[i] = types.NewTx(&types.LegacyTx{Nonce: uint64(i), Gas: gas})
	}
	return txs
}

func (b *detTestBlock) txHashes(txs types.Transactions) []common.Hash {
	hashes := make([]common.Hash, len(txs))
	for i, tx := range txs {
		hashes[i] = tx.Hash()
	}
	return hashes
}

func (b *detTestBlock) newRuntime(t *testing.T, blockState parallel.BlockState, statedb *state.StateDB, rec *detExecRecorder) *Runtime {
	t.Helper()
	txs := b.txs()
	gasLimit := b.blockGasLimit
	if gasLimit == 0 {
		gasLimit = 10_000_000
	}
	factory := func(base parallel.BlockState, txHash common.Hash, txIndex int, workerID int, snapshotVersion parallel.ObjectVersion) parallel.TxnState {
		if b.delta {
			return parallel.NewParallelDeltaTxnState(base, txHash, txIndex, workerID, snapshotVersion)
		}
		if rec != nil {
			return &detRecordingTxnState{
				BaseTxnState: parallel.NewBaseTxnState(base, txHash, txIndex, workerID, snapshotVersion),
				rec:          rec,
			}
		}
		return parallel.NewParallelBaseTxnState(base, txHash, txIndex, workerID, snapshotVersion)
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
			attempt := 1
			if rec != nil {
				rec.mu.Lock()
				hook := rec.execHook
				bump := rec.perTxGasBump
				execErr := rec.perTxExecErr[txIndex]
				failFlag := rec.perTxFailFlag[txIndex]
				rec.execCalls[txIndex]++
				attempt = rec.execCalls[txIndex]
				rec.execWorkers[txIndex] = append(rec.execWorkers[txIndex], workerID)
				rec.mu.Unlock()
				if hook != nil {
					if err := hook(ctx, txIndex); err != nil {
						return nil, err
					}
				}
				if bump > 0 {
					bumpTopLevelGasConsumed(evm, bump*uint64(txIndex+1))
				}
				if b.applyWithAttempt == nil {
					if execErr != nil {
						return &ExecutionResult{Err: execErr}, nil
					}
					if failFlag {
						return &ExecutionResult{GasUsed: uint64(txIndex + 1), Failed: true}, nil
					}
				}
			}
			if b.applyWithRemaining != nil {
				gasUsed, execErr, failed := b.applyWithRemaining(txIndex, attempt, txState, remainingGas)
				return &ExecutionResult{GasUsed: gasUsed, Err: execErr, Failed: failed}, nil
			}
			if b.applyWithAttempt != nil {
				gasUsed, execErr, failed := b.applyWithAttempt(txIndex, attempt, txState)
				return &ExecutionResult{GasUsed: gasUsed, Err: execErr, Failed: failed}, nil
			}
			gasUsed := b.apply(txIndex, txState)
			return &ExecutionResult{GasUsed: gasUsed}, nil
		},
		BuildReceipt: func(txIndex int, txState parallel.TxnState, exec *ExecutionResult, cumulativeGasUsed uint64) *types.Receipt {
			return &types.Receipt{
				TransactionIndex:  uint(txIndex),
				CumulativeGasUsed: cumulativeGasUsed,
				GasUsed:           exec.GasUsed,
			}
		},
		WriteBack: func() error { return blockState.WriteBack(false) },
	}
}

// buildDetBlockSTM constructs the executor over a fresh seeded StateDB
// without running it, so tests can install observation hooks first.
func buildDetBlockSTM(t *testing.T, b *detTestBlock, workers int, rec *detExecRecorder) (*DeterministicBlockSTMExecutor, *state.StateDB) {
	t.Helper()
	statedb := newDetTestStateDB(t, b.seed)
	txs := b.txs()
	blockState := parallel.NewStateDBDeterministicBlockSTMBlockState(statedb, b.txHashes(txs), workers)
	rt := b.newRuntime(t, blockState, statedb, rec)
	exec, err := newDeterministicBlockSTMExecutor(Config{Workers: workers}, rt)
	if err != nil {
		t.Fatalf("constructor: %v", err)
	}
	return exec, statedb
}

// runDetBlockSTM runs the block on the deterministic BlockSTM executor over
// a fresh seeded StateDB and returns the run result plus the finalized
// StateDB.
func runDetBlockSTM(t *testing.T, b *detTestBlock, workers int, rec *detExecRecorder) (RunResult, *state.StateDB, error) {
	t.Helper()
	exec, statedb := buildDetBlockSTM(t, b, workers, rec)
	res, err := exec.Run(context.Background())
	return res, statedb, err
}

// runSequentialReference runs the same block on the sequential executor over
// an identically seeded StateDB with the last-writer-wins store.
func runSequentialReference(t *testing.T, b *detTestBlock, rec *detExecRecorder) (RunResult, *state.StateDB) {
	t.Helper()
	statedb := newDetTestStateDB(t, b.seed)
	txs := b.txs()
	blockState := parallel.NewStateDBLastWriterBlockState(statedb, b.txHashes(txs), 1, nil)
	rt := b.newRuntime(t, blockState, statedb, rec)
	exec, err := newSequentialExecutor(rt)
	if err != nil {
		t.Fatalf("sequential constructor: %v", err)
	}
	res, err := exec.Run(context.Background())
	if err != nil {
		t.Fatalf("sequential run: %v", err)
	}
	return res, statedb
}

func requireReceiptsEqual(t *testing.T, want, got RunResult, txCount int) {
	t.Helper()
	if len(want.Receipts) != txCount || len(got.Receipts) != txCount {
		t.Fatalf("receipt counts: want %d/%d got %d", txCount, len(want.Receipts), len(got.Receipts))
	}
	for i := 0; i < txCount; i++ {
		w, g := want.Receipts[i], got.Receipts[i]
		if w.GasUsed != g.GasUsed || w.CumulativeGasUsed != g.CumulativeGasUsed {
			t.Fatalf("receipt %d: want (gas %d, cum %d), got (gas %d, cum %d)", i, w.GasUsed, w.CumulativeGasUsed, g.GasUsed, g.CumulativeGasUsed)
		}
	}
}

// ============================ executor tests ============================

var detHotAddr = common.HexToAddress("0x00000000000000000000000000000000000000aa")
var detHotSlot = common.HexToHash("0x01")

// A read-modify-write chain: every tx increments the same slot. Maximally
// conflicting; the final value must equal the tx count and receipts must
// match the sequential reference exactly.
func detRMWBlock(txCount int) *detTestBlock {
	return &detTestBlock{
		txCount: txCount,
		seed: func(s *state.StateDB) {
			s.CreateAccount(detHotAddr)
			s.SetNonce(detHotAddr, 1)
		},
		apply: func(txIndex int, txState parallel.TxnState) uint64 {
			cur := txState.GetState(detHotAddr, detHotSlot, stateconf.SkipStateKeyTransformation())
			next := new(uint256.Int).AddUint64(new(uint256.Int).SetBytes(cur.Bytes()), 1)
			txState.SetState(detHotAddr, detHotSlot, next.Bytes32(), stateconf.SkipStateKeyTransformation())
			return uint64(txIndex + 1)
		},
	}
}

func TestDetBlockSTMExecutorMatchesSequentialOnRMWConflicts(t *testing.T) {
	for _, workers := range []int{1, 2, 4} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			block := detRMWBlock(12)
			seqRes, seqState := runSequentialReference(t, block, nil)
			detRes, detState, err := runDetBlockSTM(t, block, workers, nil)
			if err != nil {
				t.Fatalf("run: %v", err)
			}
			requireReceiptsEqual(t, seqRes, detRes, block.txCount)
			wantSlot := seqState.GetState(detHotAddr, detHotSlot, stateconf.SkipStateKeyTransformation())
			gotSlot := detState.GetState(detHotAddr, detHotSlot, stateconf.SkipStateKeyTransformation())
			if wantSlot != gotSlot {
				t.Fatalf("final slot: want %v got %v", wantSlot, gotSlot)
			}
			if got := new(uint256.Int).SetBytes(gotSlot.Bytes()).Uint64(); got != uint64(block.txCount) {
				t.Fatalf("final counter %d, want %d", got, block.txCount)
			}
		})
	}
}

// Hot-key balance deltas under the Delta txn state: commuting AddBalance
// calls must converge to the same final balance as the sequential reference.
func TestDetBlockSTMExecutorMatchesSequentialOnDeltas(t *testing.T) {
	block := &detTestBlock{
		txCount: 10,
		delta:   true,
		seed: func(s *state.StateDB) {
			s.CreateAccount(detHotAddr)
			s.SetNonce(detHotAddr, 1)
			s.SetBalance(detHotAddr, uint256.NewInt(1000))
		},
		apply: func(txIndex int, txState parallel.TxnState) uint64 {
			txState.AddBalance(detHotAddr, uint256.NewInt(uint64(txIndex+1)))
			return 5
		},
	}
	seqRes, seqState := runSequentialReference(t, block, nil)
	detRes, detState, err := runDetBlockSTM(t, block, 4, nil)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	requireReceiptsEqual(t, seqRes, detRes, block.txCount)
	if want, got := seqState.GetBalance(detHotAddr), detState.GetBalance(detHotAddr); want.Cmp(got) != 0 {
		t.Fatalf("final balance want %v got %v", want, got)
	}
}

// EIP-6780 shape: tx0 creates a contract, writes code, and destructs it in
// the same transaction; tx1 must observe no code.
func TestDetBlockSTMExecutorSameTxCreateDestruct(t *testing.T) {
	target := common.HexToAddress("0x00000000000000000000000000000000000000bb")
	observed := make([]int, 2)
	block := &detTestBlock{
		txCount: 2,
		seed: func(s *state.StateDB) {
			s.CreateAccount(detHotAddr)
			s.SetNonce(detHotAddr, 1)
		},
		apply: func(txIndex int, txState parallel.TxnState) uint64 {
			switch txIndex {
			case 0:
				txState.CreateAccount(target)
				txState.SetCode(target, []byte{0x60, 0x00})
				txState.Selfdestruct6780(target)
			case 1:
				observed[1] = txState.GetCodeSize(target)
			}
			return uint64(txIndex + 1)
		},
	}
	_, detState, err := runDetBlockSTM(t, block, 2, nil)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if observed[1] != 0 {
		t.Fatalf("tx1 observed code size %d for a destructed contract", observed[1])
	}
	if detState.Exist(target) {
		t.Fatalf("destructed contract must not survive write-back")
	}
}

// Schedule determinism: repeated runs — including runs with adversarial
// wall-clock delays injected into execution — must produce identical
// execution counts, worker assignments, and snapshot cutoffs, not merely
// identical outputs.
func TestDetBlockSTMExecutorScheduleDeterminism(t *testing.T) {
	type schedule struct {
		execCalls   map[int]int
		execWorkers map[int][]int
		snapshotGas map[int][]uint64
	}
	capture := func(delayTx int, delay time.Duration) schedule {
		block := detRMWBlock(8)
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
		_, _, err := runDetBlockSTM(t, block, 3, rec)
		if err != nil {
			t.Fatalf("run: %v", err)
		}
		return schedule{execCalls: rec.execCalls, execWorkers: rec.execWorkers, snapshotGas: rec.snapshotGas}
	}

	base := capture(-1, 0)
	for run := 0; run < 4; run++ {
		delayTx := run % 3
		got := capture(delayTx, time.Duration(run)*2*time.Millisecond)
		for tx := 0; tx < 8; tx++ {
			if base.execCalls[tx] != got.execCalls[tx] {
				t.Fatalf("run %d: tx %d exec count %d != %d", run, tx, got.execCalls[tx], base.execCalls[tx])
			}
			if fmt.Sprint(base.execWorkers[tx]) != fmt.Sprint(got.execWorkers[tx]) {
				t.Fatalf("run %d: tx %d workers %v != %v", run, tx, got.execWorkers[tx], base.execWorkers[tx])
			}
			if fmt.Sprint(base.snapshotGas[tx]) != fmt.Sprint(got.snapshotGas[tx]) {
				t.Fatalf("run %d: tx %d snapshots %v != %v", run, tx, got.snapshotGas[tx], base.snapshotGas[tx])
			}
		}
	}
}

// Cancellation must reach the spin loops and return an error promptly.
func TestDetBlockSTMExecutorCancellation(t *testing.T) {
	block := detRMWBlock(4)
	rec := newDetExecRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	rec.execHook = func(hctx context.Context, txIndex int) error {
		if txIndex == 1 {
			cancel()
			<-hctx.Done()
			return hctx.Err()
		}
		return nil
	}
	statedb := newDetTestStateDB(t, block.seed)
	txs := block.txs()
	blockState := parallel.NewStateDBDeterministicBlockSTMBlockState(statedb, block.txHashes(txs), 2)
	rt := block.newRuntime(t, blockState, statedb, rec)
	exec, err := newDeterministicBlockSTMExecutor(Config{Workers: 2}, rt)
	if err != nil {
		t.Fatalf("constructor: %v", err)
	}
	doneCh := make(chan error, 1)
	go func() {
		_, err := exec.Run(ctx)
		doneCh <- err
	}()
	select {
	case err := <-doneCh:
		if err == nil {
			t.Fatalf("cancelled run must return an error")
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("cancelled run did not return")
	}
}

// A transaction whose gas limit exceeds the per-worker budget is a
// deterministic invalid-block error at the claim boundary.
func TestDetBlockSTMExecutorWorkerBudgetExhaustion(t *testing.T) {
	block := detRMWBlock(2)
	block.blockGasLimit = 10_000 // below the 21_000 tx gas limit
	_, _, err := runDetBlockSTM(t, block, 2, nil)
	if err == nil {
		t.Fatalf("expected admission failure")
	}
	var txErr *TxIndexedError
	if !errors.As(err, &txErr) || txErr.Index != 0 {
		t.Fatalf("expected TxIndexedError for tx 0, got %v", err)
	}
}

// A final failed application (exec.Err) fails the block deterministically in
// tx order; Failed==true results flow through as normal failed receipts.
func TestDetBlockSTMExecutorFinalExecErrAndFailedReceipts(t *testing.T) {
	block := detRMWBlock(3)
	rec := newDetExecRecorder()
	rec.perTxExecErr = map[int]error{1: fmt.Errorf("nonce too low")}
	_, _, err := runDetBlockSTM(t, block, 2, rec)
	var txErr *TxIndexedError
	if !errors.As(err, &txErr) || txErr.Index != 1 {
		t.Fatalf("expected TxIndexedError for tx 1, got %v", err)
	}

	block = detRMWBlock(3)
	rec = newDetExecRecorder()
	rec.perTxFailFlag = map[int]bool{1: true}
	res, _, err := runDetBlockSTM(t, block, 2, rec)
	if err != nil {
		t.Fatalf("failed-receipt run must succeed: %v", err)
	}
	if len(res.Receipts) != 3 || res.Receipts[1].GasUsed != 2 {
		t.Fatalf("failed tx must still produce its receipt: %+v", res.Receipts)
	}
}

// Factory wiring: registered under FactoryByType, and rejects builders that
// cannot construct the deterministic BlockSTM runtime.
func TestDetBlockSTMExecutorFactory(t *testing.T) {
	if FactoryByType(ExecutorTypeDeterministicBlockSTM) == nil {
		t.Fatalf("factory not registered")
	}
	if _, err := NewDeterministicBlockSTMExecutorFactory(Config{}, nilRuntimeBuilder{}); err == nil {
		t.Fatalf("builder without the extension interface must be rejected")
	}
}

// Cumulative block gas cap at finalization: the per-worker clock only grows
// by pre-charges in this harness, so admission stays satisfied while the
// reported GasUsed blows the block cap.
func TestDetBlockSTMExecutorCumulativeGasCap(t *testing.T) {
	block := detRMWBlock(3)
	block.blockGasLimit = 100_000
	block.apply = func(txIndex int, txState parallel.TxnState) uint64 {
		return 40_000 // cumulative 120_000 exceeds the cap at tx 2
	}
	_, _, err := runDetBlockSTM(t, block, 1, nil)
	var txErr *TxIndexedError
	if !errors.As(err, &txErr) || txErr.Index != 2 {
		t.Fatalf("expected cumulative cap error at tx 2, got %v", err)
	}
}
