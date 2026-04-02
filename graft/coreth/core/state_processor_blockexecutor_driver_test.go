package core

import (
	"context"
	"crypto/ecdsa"
	"math/big"
	"sync"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/consensus/dummy"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/crypto"
	"github.com/ava-labs/libevm/libevm/stateconf"
	"github.com/ava-labs/libevm/trie"
	"github.com/holiman/uint256"
)

type validateWorkerRecordingBlockState struct {
	inner             parallel.BlockState
	validateWorkerIDs []int
}

type validateAlwaysPassBlockState struct {
	inner parallel.BlockState
}

func (b *validateWorkerRecordingBlockState) Exists(addr common.Address, workerID int, snapshotVersion parallel.ObjectVersion) (*parallel.VersionedExistence, error) {
	return b.inner.Exists(addr, workerID, snapshotVersion)
}

func (b *validateWorkerRecordingBlockState) Read(addr common.Address, key parallel.AccountFieldKey, workerID int, snapshotVersion parallel.ObjectVersion) (*parallel.VersionedValue, error) {
	return b.inner.Read(addr, key, workerID, snapshotVersion)
}

func (b *validateWorkerRecordingBlockState) Logs() []*types.Log {
	return b.inner.Logs()
}

func (b *validateWorkerRecordingBlockState) ApplyWriteSet(txIndex int, version parallel.ObjectVersion, ws *parallel.TxWriteSet) error {
	return b.inner.ApplyWriteSet(txIndex, version, ws)
}

func (b *validateWorkerRecordingBlockState) AddLogs(txIndex int, logs []*types.Log) error {
	return b.inner.AddLogs(txIndex, logs)
}

func (b *validateWorkerRecordingBlockState) AddPreimages(txIndex int, preimages map[common.Hash][]byte) error {
	return b.inner.AddPreimages(txIndex, preimages)
}

func (b *validateWorkerRecordingBlockState) ValidateReadSet(rs *parallel.TxReadSet, snapshotVersion parallel.ObjectVersion, workerID int) bool {
	b.validateWorkerIDs = append(b.validateWorkerIDs, workerID)
	return b.inner.ValidateReadSet(rs, snapshotVersion, workerID)
}

func (b *validateWorkerRecordingBlockState) WriteBack(deleteEmptyObjects bool) error {
	return b.inner.WriteBack(deleteEmptyObjects)
}

func (b *validateWorkerRecordingBlockState) Commit(block uint64, deleteEmptyObjects bool, opts ...stateconf.StateDBCommitOption) (common.Hash, error) {
	return b.inner.Commit(block, deleteEmptyObjects, opts...)
}

func (b *validateAlwaysPassBlockState) Exists(addr common.Address, workerID int, snapshotVersion parallel.ObjectVersion) (*parallel.VersionedExistence, error) {
	return b.inner.Exists(addr, workerID, snapshotVersion)
}

func (b *validateAlwaysPassBlockState) Read(addr common.Address, key parallel.AccountFieldKey, workerID int, snapshotVersion parallel.ObjectVersion) (*parallel.VersionedValue, error) {
	return b.inner.Read(addr, key, workerID, snapshotVersion)
}

func (b *validateAlwaysPassBlockState) Logs() []*types.Log {
	return b.inner.Logs()
}

func (b *validateAlwaysPassBlockState) ApplyWriteSet(txIndex int, version parallel.ObjectVersion, ws *parallel.TxWriteSet) error {
	return b.inner.ApplyWriteSet(txIndex, version, ws)
}

func (b *validateAlwaysPassBlockState) AddLogs(txIndex int, logs []*types.Log) error {
	return b.inner.AddLogs(txIndex, logs)
}

func (b *validateAlwaysPassBlockState) AddPreimages(txIndex int, preimages map[common.Hash][]byte) error {
	return b.inner.AddPreimages(txIndex, preimages)
}

func (b *validateAlwaysPassBlockState) ValidateReadSet(_ *parallel.TxReadSet, _ parallel.ObjectVersion, _ int) bool {
	return true
}

func (b *validateAlwaysPassBlockState) WriteBack(deleteEmptyObjects bool) error {
	return b.inner.WriteBack(deleteEmptyObjects)
}

func (b *validateAlwaysPassBlockState) Commit(block uint64, deleteEmptyObjects bool, opts ...stateconf.StateDBCommitOption) (common.Hash, error) {
	return b.inner.Commit(block, deleteEmptyObjects, opts...)
}

func makeSignedLegacyTx(t *testing.T, key *ecdsa.PrivateKey, signer types.Signer, nonce uint64, to common.Address, gasLimit uint64) *types.Transaction {
	t.Helper()
	tx, err := types.SignTx(types.NewTransaction(
		nonce,
		to,
		big.NewInt(1),
		gasLimit,
		big.NewInt(225000000000),
		nil,
	), signer, key)
	if err != nil {
		t.Fatalf("failed to sign tx: %v", err)
	}
	return tx
}

func newDriverTestSetup(t *testing.T, gasLimit uint64, alloc types.GenesisAlloc, txs types.Transactions, vmCfg vm.Config) (*BlockChain, *stateProcessorBlockExecutorDriver, *state.StateDB) {
	return newDriverTestSetupWithTxnStateFactory(t, gasLimit, alloc, txs, vmCfg, parallel.NewParallelDeltaTxnState)
}

func newDriverTestSetupWithTxnStateFactory(t *testing.T, gasLimit uint64, alloc types.GenesisAlloc, txs types.Transactions, vmCfg vm.Config, txStateFactory parallel.TxnStateFactory) (*BlockChain, *stateProcessorBlockExecutorDriver, *state.StateDB) {
	t.Helper()
	cfg := *params.TestChainConfig
	config := &cfg

	db := rawdb.NewMemoryDatabase()
	gspec := &Genesis{
		Config:   config,
		Alloc:    alloc,
		GasLimit: gasLimit,
	}

	blockchain, err := NewBlockChain(db, DefaultCacheConfig, gspec, dummy.NewCoinbaseFaker(), vmCfg, common.Hash{}, false)
	if err != nil {
		t.Fatalf("failed to create blockchain: %v", err)
	}

	parent := gspec.ToBlock()
	header := &types.Header{
		ParentHash: parent.Hash(),
		Coinbase:   parent.Coinbase(),
		Difficulty: big.NewInt(1),
		GasLimit:   gasLimit,
		Number:     new(big.Int).Add(parent.Number(), common.Big1),
		Time:       parent.Time() + 1,
		UncleHash:  types.EmptyUncleHash,
		BaseFee:    big.NewInt(1),
	}
	block := types.NewBlock(header, txs, nil, nil, trie.NewStackTrie(nil))

	statedb, err := blockchain.StateAt(parent.Root())
	if err != nil {
		t.Fatalf("failed to open parent state: %v", err)
	}

	txHashes := make([]common.Hash, len(txs))
	for i, tx := range txs {
		txHashes[i] = tx.Hash()
	}
	workerCount := vmCfg.ParallelExecutionWorkers
	if workerCount <= 0 {
		workerCount = 1
	}
	blockState := parallel.NewStateDBLastWriterBlockState(statedb, txHashes, workerCount)
	driver, err := newStateProcessorBlockExecutorDriver(config, blockchain, block, blockState, vmCfg, txStateFactory)
	if err != nil {
		t.Fatalf("failed to create driver: %v", err)
	}

	return blockchain, driver, statedb
}

func TestStateProcessorBlockExecutorDriverExecuteCommitWriteBack(t *testing.T) {
	key1, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	sender := crypto.PubkeyToAddress(key1.PublicKey)
	receiver := common.HexToAddress("0x1111111111111111111111111111111111111111")

	alloc := types.GenesisAlloc{
		sender: {Balance: big.NewInt(9_000_000_000_000_000_000)},
	}

	cfg := *params.TestChainConfig
	signer := types.MakeSigner(&cfg, big.NewInt(1), 1)
	tx := makeSignedLegacyTx(t, key1, signer, 0, receiver, 21000)

	blockchain, driver, statedb := newDriverTestSetup(t, 1_000_000, alloc, types.Transactions{tx}, vm.Config{})
	defer blockchain.Stop()

	if !statedb.GetBalance(receiver).IsZero() {
		t.Fatalf("expected receiver to start with zero balance")
	}

	if err := driver.Execute(blockexecutor.WithWorkerID(context.Background(), 0), 0, 1); err != nil {
		t.Fatalf("execute failed: %v", err)
	}
	if execution := driver.slots[0].data.Load(); execution == nil {
		t.Fatalf("expected execution data to be recorded")
	} else if execution.err != nil {
		t.Fatalf("unexpected execution error: %v", execution.err)
	}
	result, err := driver.Commit(0)
	if err != nil {
		t.Fatalf("commit failed: %v", err)
	}
	if result == nil {
		t.Fatalf("expected non-nil receipt")
	}
	receipt := result.Receipt
	if receipt == nil {
		t.Fatalf("expected non-nil receipt")
	}
	if receipt.CumulativeGasUsed != receipt.GasUsed {
		t.Fatalf("unexpected cumulative gas: got %d want %d", receipt.CumulativeGasUsed, receipt.GasUsed)
	}
	if len(receipt.Logs) != 0 {
		t.Fatalf("unexpected logs: %d", len(receipt.Logs))
	}
	if !statedb.GetBalance(receiver).IsZero() {
		t.Fatalf("state should not be materialized before WriteBack")
	}
	if execution := driver.slots[0].data.Load(); execution != nil {
		t.Fatalf("expected execution data slot to be cleared after commit")
	}

	if err := driver.blockState.WriteBack(true); err != nil {
		t.Fatalf("writeback failed: %v", err)
	}
	if statedb.GetBalance(receiver).Cmp(uint256.NewInt(1)) != 0 {
		t.Fatalf("unexpected receiver balance after writeback: %s", statedb.GetBalance(receiver))
	}
}

func TestStateProcessorBlockExecutorDriverAtomicGasLimitOnCommit(t *testing.T) {
	key1, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	key2, _ := crypto.HexToECDSA("8a1f9a8f3f709e18e0ad2ef889ca7d57f7d2f1d7f181f7f4a45f4a3f8f8c1a21")
	sender1 := crypto.PubkeyToAddress(key1.PublicKey)
	sender2 := crypto.PubkeyToAddress(key2.PublicKey)
	receiver := common.HexToAddress("0x2222222222222222222222222222222222222222")

	alloc := types.GenesisAlloc{
		sender1: {Balance: big.NewInt(9_000_000_000_000_000_000)},
		sender2: {Balance: big.NewInt(9_000_000_000_000_000_000)},
	}

	cfg := *params.TestChainConfig
	signer := types.MakeSigner(&cfg, big.NewInt(1), 1)
	tx0 := makeSignedLegacyTx(t, key1, signer, 0, receiver, 21000)
	tx1 := makeSignedLegacyTx(t, key2, signer, 0, receiver, 21000)

	blockchain, driver, _ := newDriverTestSetup(t, 21000, alloc, types.Transactions{tx0, tx1}, vm.Config{})
	defer blockchain.Stop()

	if err := driver.Execute(blockexecutor.WithWorkerID(context.Background(), 0), 0, 1); err != nil {
		t.Fatalf("execute tx0 failed: %v", err)
	}
	if err := driver.Execute(blockexecutor.WithWorkerID(context.Background(), 0), 1, 1); err != nil {
		t.Fatalf("execute tx1 failed: %v", err)
	}

	if _, err := driver.Commit(0); err != nil {
		t.Fatalf("commit tx0 failed: %v", err)
	}
	if _, err := driver.Commit(1); err != ErrGasLimitReached {
		t.Fatalf("expected ErrGasLimitReached on tx1 commit, got %v", err)
	}
}

func TestStateProcessorBlockExecutorDriverCommitChecksTxGasLimitAgainstRemainingBlockGas(t *testing.T) {
	key1, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	key2, _ := crypto.HexToECDSA("8a1f9a8f3f709e18e0ad2ef889ca7d57f7d2f1d7f181f7f4a45f4a3f8f8c1a21")
	sender1 := crypto.PubkeyToAddress(key1.PublicKey)
	sender2 := crypto.PubkeyToAddress(key2.PublicKey)
	receiver0 := common.HexToAddress("0x2323232323232323232323232323232323232323")
	receiver1 := common.HexToAddress("0x2424242424242424242424242424242424242424")

	alloc := types.GenesisAlloc{
		sender1: {Balance: big.NewInt(9_000_000_000_000_000_000)},
		sender2: {Balance: big.NewInt(9_000_000_000_000_000_000)},
	}

	cfg := *params.TestChainConfig
	signer := types.MakeSigner(&cfg, big.NewInt(1), 1)
	tx0 := makeSignedLegacyTx(t, key1, signer, 0, receiver0, 30_000)
	tx1 := makeSignedLegacyTx(t, key2, signer, 0, receiver1, 50_000)

	blockchain, driver, _ := newDriverTestSetup(t, 60_000, alloc, types.Transactions{tx0, tx1}, vm.Config{ParallelExecutionWorkers: 2})
	defer blockchain.Stop()
	driver.blockState = &validateAlwaysPassBlockState{inner: driver.blockState}

	// Speculatively execute tx1 while the full block gas limit is still available.
	if err := driver.Execute(blockexecutor.WithWorkerID(context.Background(), 1), 1, 1); err != nil {
		t.Fatalf("execute tx1 failed: %v", err)
	}
	// Canonical tx0 commits first and leaves only 39,000 gas remaining.
	if err := driver.Execute(blockexecutor.WithWorkerID(context.Background(), 0), 0, 1); err != nil {
		t.Fatalf("execute tx0 failed: %v", err)
	}
	if _, err := driver.Commit(0); err != nil {
		t.Fatalf("commit tx0 failed: %v", err)
	}

	valid, err := driver.Validate(blockexecutor.WithWorkerID(context.Background(), 1), 1)
	if err != nil {
		t.Fatalf("validate tx1 failed: %v", err)
	}
	if !valid {
		t.Fatalf("expected validation to succeed when read-set is unchanged")
	}
	if _, err := driver.Commit(1); err != ErrGasLimitReached {
		t.Fatalf("expected ErrGasLimitReached during commit, got %v", err)
	}
}

func TestStateProcessorBlockExecutorDriverExecuteRequiresWorkerID(t *testing.T) {
	key1, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	sender := crypto.PubkeyToAddress(key1.PublicKey)
	receiver := common.HexToAddress("0x1212121212121212121212121212121212121212")

	alloc := types.GenesisAlloc{
		sender: {Balance: big.NewInt(9_000_000_000_000_000_000)},
	}

	cfg := *params.TestChainConfig
	signer := types.MakeSigner(&cfg, big.NewInt(1), 1)
	tx := makeSignedLegacyTx(t, key1, signer, 0, receiver, 21000)

	blockchain, driver, _ := newDriverTestSetup(t, 1_000_000, alloc, types.Transactions{tx}, vm.Config{ParallelExecutionWorkers: 1})
	defer blockchain.Stop()

	err := driver.Execute(context.Background(), 0, 1)
	if err == nil || err.Error() != "missing worker ID in execution context" {
		t.Fatalf("expected missing worker ID error, got %v", err)
	}
}

func TestStateProcessorBlockExecutorDriverExecuteRejectsOutOfRangeWorkerID(t *testing.T) {
	key1, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	sender := crypto.PubkeyToAddress(key1.PublicKey)
	receiver := common.HexToAddress("0x3434343434343434343434343434343434343434")

	alloc := types.GenesisAlloc{
		sender: {Balance: big.NewInt(9_000_000_000_000_000_000)},
	}

	cfg := *params.TestChainConfig
	signer := types.MakeSigner(&cfg, big.NewInt(1), 1)
	tx := makeSignedLegacyTx(t, key1, signer, 0, receiver, 21000)

	blockchain, driver, _ := newDriverTestSetup(t, 1_000_000, alloc, types.Transactions{tx}, vm.Config{ParallelExecutionWorkers: 1})
	defer blockchain.Stop()

	err := driver.Execute(blockexecutor.WithWorkerID(context.Background(), 1), 0, 1)
	if err == nil || err.Error() != "worker ID 1 out of range [0,1)" {
		t.Fatalf("expected out-of-range worker ID error, got %v", err)
	}
}

func TestStateProcessorBlockExecutorDriverConcurrentExecute(t *testing.T) {
	key1, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	key2, _ := crypto.HexToECDSA("8a1f9a8f3f709e18e0ad2ef889ca7d57f7d2f1d7f181f7f4a45f4a3f8f8c1a21")
	sender1 := crypto.PubkeyToAddress(key1.PublicKey)
	sender2 := crypto.PubkeyToAddress(key2.PublicKey)
	receiver := common.HexToAddress("0x3333333333333333333333333333333333333333")

	alloc := types.GenesisAlloc{
		sender1: {Balance: big.NewInt(9_000_000_000_000_000_000)},
		sender2: {Balance: big.NewInt(9_000_000_000_000_000_000)},
	}

	cfg := *params.TestChainConfig
	signer := types.MakeSigner(&cfg, big.NewInt(1), 1)
	tx0 := makeSignedLegacyTx(t, key1, signer, 0, receiver, 21000)
	tx1 := makeSignedLegacyTx(t, key2, signer, 0, receiver, 21000)

	blockchain, driver, _ := newDriverTestSetup(t, 1_000_000, alloc, types.Transactions{tx0, tx1}, vm.Config{ParallelExecutionWorkers: 2})
	defer blockchain.Stop()

	var (
		wg   sync.WaitGroup
		errs [2]error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		err := driver.Execute(blockexecutor.WithWorkerID(context.Background(), 0), 0, 1)
		errs[0] = err
	}()
	go func() {
		defer wg.Done()
		err := driver.Execute(blockexecutor.WithWorkerID(context.Background(), 1), 1, 1)
		errs[1] = err
	}()
	wg.Wait()

	if errs[0] != nil || errs[1] != nil {
		t.Fatalf("concurrent execute failed: err0=%v err1=%v", errs[0], errs[1])
	}
	if _, err := driver.Commit(0); err != nil {
		t.Fatalf("commit tx0 failed: %v", err)
	}
	if _, err := driver.Commit(1); err != nil {
		t.Fatalf("commit tx1 failed: %v", err)
	}
}

func TestStateProcessorBlockExecutorDriverValidateUsesValidatingWorkerID(t *testing.T) {
	key1, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	sender := crypto.PubkeyToAddress(key1.PublicKey)
	receiver := common.HexToAddress("0x4545454545454545454545454545454545454545")

	alloc := types.GenesisAlloc{
		sender: {Balance: big.NewInt(9_000_000_000_000_000_000)},
	}

	cfg := *params.TestChainConfig
	signer := types.MakeSigner(&cfg, big.NewInt(1), 1)
	tx := makeSignedLegacyTx(t, key1, signer, 0, receiver, 21000)

	blockchain, driver, statedb := newDriverTestSetup(t, 1_000_000, alloc, types.Transactions{tx}, vm.Config{ParallelExecutionWorkers: 2})
	defer blockchain.Stop()

	txHashes := []common.Hash{tx.Hash()}
	recordingBlockState := &validateWorkerRecordingBlockState{
		inner: parallel.NewStateDBLastWriterBlockState(statedb, txHashes, 2),
	}
	driver.blockState = recordingBlockState

	if err := driver.Execute(blockexecutor.WithWorkerID(context.Background(), 0), 0, 1); err != nil {
		t.Fatalf("execute failed: %v", err)
	}
	valid, err := driver.Validate(blockexecutor.WithWorkerID(context.Background(), 1), 0)
	if err != nil {
		t.Fatalf("validate failed: %v", err)
	}
	if !valid {
		t.Fatalf("expected read-set validation to succeed")
	}
	if len(recordingBlockState.validateWorkerIDs) != 1 || recordingBlockState.validateWorkerIDs[0] != 1 {
		t.Fatalf("expected validation to use worker 1, got %v", recordingBlockState.validateWorkerIDs)
	}
}

func TestStateProcessorBlockExecutorDriverReusesEVMSequentialExecute(t *testing.T) {
	key1, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	key2, _ := crypto.HexToECDSA("8a1f9a8f3f709e18e0ad2ef889ca7d57f7d2f1d7f181f7f4a45f4a3f8f8c1a21")
	sender1 := crypto.PubkeyToAddress(key1.PublicKey)
	sender2 := crypto.PubkeyToAddress(key2.PublicKey)
	receiver := common.HexToAddress("0x4444444444444444444444444444444444444444")

	alloc := types.GenesisAlloc{
		sender1: {Balance: big.NewInt(9_000_000_000_000_000_000)},
		sender2: {Balance: big.NewInt(9_000_000_000_000_000_000)},
	}

	cfg := *params.TestChainConfig
	signer := types.MakeSigner(&cfg, big.NewInt(1), 1)
	tx0 := makeSignedLegacyTx(t, key1, signer, 0, receiver, 21000)
	tx1 := makeSignedLegacyTx(t, key2, signer, 0, receiver, 21000)

	blockchain, driver, _ := newDriverTestSetup(t, 1_000_000, alloc, types.Transactions{tx0, tx1}, vm.Config{ParallelExecutionWorkers: 2})
	defer blockchain.Stop()

	ctx := blockexecutor.WithWorkerID(context.Background(), 0)
	slotEVM := driver.evmByWorker[0]
	if slotEVM == nil {
		t.Fatalf("expected preinitialized worker EVM")
	}
	if err := driver.Execute(ctx, 0, 1); err != nil {
		t.Fatalf("execute tx0 failed: %v", err)
	}
	if err := driver.Execute(ctx, 1, 1); err != nil {
		t.Fatalf("execute tx1 failed: %v", err)
	}
	if driver.evmByWorker[0] != slotEVM {
		t.Fatalf("expected worker 0 EVM pointer to be stable across executes")
	}
}

func TestStateProcessorBlockExecutorDriverReusesTxnStateAcrossSequentialExecute(t *testing.T) {
	key1, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	key2, _ := crypto.HexToECDSA("8a1f9a8f3f709e18e0ad2ef889ca7d57f7d2f1d7f181f7f4a45f4a3f8f8c1a21")
	sender1 := crypto.PubkeyToAddress(key1.PublicKey)
	sender2 := crypto.PubkeyToAddress(key2.PublicKey)
	receiver := common.HexToAddress("0x4545454545454545454545454545454545454545")

	alloc := types.GenesisAlloc{
		sender1: {Balance: big.NewInt(9_000_000_000_000_000_000)},
		sender2: {Balance: big.NewInt(9_000_000_000_000_000_000)},
	}

	cfg := *params.TestChainConfig
	signer := types.MakeSigner(&cfg, big.NewInt(1), 1)
	tx0 := makeSignedLegacyTx(t, key1, signer, 0, receiver, 21000)
	tx1 := makeSignedLegacyTx(t, key2, signer, 0, receiver, 21000)

	blockchain, driver, _ := newDriverTestSetup(t, 1_000_000, alloc, types.Transactions{tx0, tx1}, vm.Config{ParallelExecutionWorkers: 1})
	defer blockchain.Stop()

	ctx := blockexecutor.WithWorkerID(context.Background(), 0)
	if err := driver.Execute(ctx, 0, 1); err != nil {
		t.Fatalf("execute tx0 failed: %v", err)
	}
	firstExecution := driver.slots[0].data.Load()
	if firstExecution == nil || firstExecution.txState == nil {
		t.Fatalf("expected tx0 execution state to be recorded")
	}
	firstTxState := firstExecution.txState
	if _, err := driver.Commit(0); err != nil {
		t.Fatalf("commit tx0 failed: %v", err)
	}

	if err := driver.Execute(ctx, 1, 1); err != nil {
		t.Fatalf("execute tx1 failed: %v", err)
	}
	secondExecution := driver.slots[1].data.Load()
	if secondExecution == nil || secondExecution.txState == nil {
		t.Fatalf("expected tx1 execution state to be recorded")
	}
	if secondExecution.txState != firstTxState {
		t.Fatalf("expected TxnState instance to be reused across sequential executes")
	}
}

func TestStateProcessorBlockExecutorDriverAcceptsPlainTxnState(t *testing.T) {
	key, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	sender := crypto.PubkeyToAddress(key.PublicKey)
	receiver := sender

	alloc := types.GenesisAlloc{
		sender: {Balance: big.NewInt(9_000_000_000_000_000_000)},
	}

	cfg := *params.TestChainConfig
	signer := types.MakeSigner(&cfg, big.NewInt(1), 1)
	tx := makeSignedLegacyTx(t, key, signer, 0, receiver, 21000)

	blockchain, driver, _ := newDriverTestSetupWithTxnStateFactory(t, 1_000_000, alloc, types.Transactions{tx}, vm.Config{ParallelExecutionWorkers: 1}, parallel.NewParallelBaseTxnState)
	defer blockchain.Stop()

	if len(driver.evmByWorker) != 1 || driver.evmByWorker[0] == nil {
		t.Fatalf("expected worker EVM to be initialized with plain TxnState placeholder")
	}

	txState := driver.acquireTxnState()
	if txState == nil {
		t.Fatalf("expected pooled txn state")
	}
	if _, ok := txState.(*parallel.BaseTxnState); !ok {
		t.Fatalf("expected plain BaseTxnState from pool, got %T", txState)
	}
	driver.releaseTxnState(txState)

	reused := driver.acquireTxnState()
	if reused != txState {
		t.Fatalf("expected plain TxnState instance to be reused from pool")
	}
	driver.releaseTxnState(reused)
}

func TestStateProcessorBlockExecutorDriverCreatesOneEVMPerWorker(t *testing.T) {
	key1, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	key2, _ := crypto.HexToECDSA("8a1f9a8f3f709e18e0ad2ef889ca7d57f7d2f1d7f181f7f4a45f4a3f8f8c1a21")
	sender1 := crypto.PubkeyToAddress(key1.PublicKey)
	sender2 := crypto.PubkeyToAddress(key2.PublicKey)
	receiver := common.HexToAddress("0x5555555555555555555555555555555555555555")

	alloc := types.GenesisAlloc{
		sender1: {Balance: big.NewInt(9_000_000_000_000_000_000)},
		sender2: {Balance: big.NewInt(9_000_000_000_000_000_000)},
	}

	cfg := *params.TestChainConfig
	signer := types.MakeSigner(&cfg, big.NewInt(1), 1)
	tx0 := makeSignedLegacyTx(t, key1, signer, 0, receiver, 21000)
	tx1 := makeSignedLegacyTx(t, key2, signer, 0, receiver, 21000)

	blockchain, driver, _ := newDriverTestSetup(t, 1_000_000, alloc, types.Transactions{tx0, tx1}, vm.Config{ParallelExecutionWorkers: 2})
	defer blockchain.Stop()

	if err := driver.Execute(blockexecutor.WithWorkerID(context.Background(), 0), 0, 1); err != nil {
		t.Fatalf("execute tx0 failed: %v", err)
	}
	if err := driver.Execute(blockexecutor.WithWorkerID(context.Background(), 1), 1, 1); err != nil {
		t.Fatalf("execute tx1 failed: %v", err)
	}
	if len(driver.evmByWorker) != 2 {
		t.Fatalf("unexpected worker EVM slot count: got %d want 2", len(driver.evmByWorker))
	}
	if driver.evmByWorker[0] == nil || driver.evmByWorker[1] == nil {
		t.Fatalf("expected non-nil preinitialized EVM slots")
	}
	if driver.evmByWorker[0] == driver.evmByWorker[1] {
		t.Fatalf("expected distinct EVM instance per worker slot")
	}
}
