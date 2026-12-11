// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package core

import (
	"context"
	"math/big"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/consensus/dummy"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/avalanchego/graft/coreth/params/extras"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/upgrade/ap0"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/upgrade/ap1"
	"github.com/ava-labs/avalanchego/graft/coreth/precompile/precompileconfig"
	"github.com/ava-labs/avalanchego/ids"
	"github.com/ava-labs/avalanchego/utils"
	"github.com/ava-labs/avalanchego/utils/constants"
	"github.com/ava-labs/avalanchego/utils/crypto/bls"
	"github.com/ava-labs/avalanchego/utils/crypto/bls/signer/localsigner"
	"github.com/ava-labs/avalanchego/utils/set"
	"github.com/ava-labs/avalanchego/vms/evm/predicate"
	"github.com/ava-labs/avalanchego/vms/platformvm/warp/payload"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/stretchr/testify/require"

	warpcontract "github.com/ava-labs/avalanchego/graft/coreth/precompile/contracts/warp"
	avalancheWarp "github.com/ava-labs/avalanchego/vms/platformvm/warp"
	ethparams "github.com/ava-labs/libevm/params"
)

// newOpLatencyTestEVM returns an EVM for the block after the genesis of a chain
// with config, in which testAddr is funded and alloc is allocated, with the
// state it runs on and the block's rules.
func newOpLatencyTestEVM(t *testing.T, config *params.ChainConfig, alloc types.GenesisAlloc) (*vm.EVM, *state.StateDB, params.Rules) {
	t.Helper()
	alloc[testAddr] = types.Account{Balance: big.NewInt(1e18)}
	var (
		gspec   = &Genesis{Config: config, Alloc: alloc, GasLimit: ap1.GasLimit}
		genesis = gspec.ToBlock()
		engine  = dummy.NewFaker()
	)
	blockchain, err := NewBlockChain(rawdb.NewMemoryDatabase(), DefaultCacheConfig, gspec, engine, vm.Config{}, common.Hash{}, false)
	require.NoError(t, err)
	t.Cleanup(blockchain.Stop)
	statedb, err := state.New(genesis.Root(), blockchain.stateCache, blockchain.snaps)
	require.NoError(t, err)

	header := GenerateBadBlock(genesis, engine, nil, blockchain.chainConfig).Header()
	evm := vm.NewEVM(NewEVMBlockContext(header, blockchain, nil), vm.TxContext{GasPrice: common.Big0}, statedb, blockchain.chainConfig, vm.Config{NoBaseFee: true})
	return evm, statedb, blockchain.chainConfig.Rules(header.Number, params.IsMergeTODO, header.Time)
}

// opLatencyTestProfiling enables profiling for the rest of the test.
func opLatencyTestProfiling(t *testing.T) {
	t.Helper()
	vm.ResetOpLatencyTxRows()
	vm.SetOpLatencyProfiling(true)
	t.Cleanup(func() {
		vm.SetOpLatencyProfiling(false)
		vm.ResetOpLatencyTxRows()
	})
}

// opLatencyTestRow returns the sample of row in rows, if any.
func opLatencyTestRow(rows *vm.OpLatencyTxRows, row vm.OpLatencyRow) (vm.OpLatencyTxRowSample, bool) {
	for _, s := range rows.Samples {
		if s.Row == row {
			return s, true
		}
	}
	return vm.OpLatencyTxRowSample{}, false
}

func TestApplyMessageOpLatency(t *testing.T) {
	var (
		eoa      = common.Address{'e', 'o', 'a'}
		contract = common.Address{'c', 'o', 'd', 'e'}
	)
	evm, statedb, rules := newOpLatencyTestEVM(t, params.TestChainConfig, types.GenesisAlloc{
		contract: {Code: []byte{byte(vm.PUSH1), 1, byte(vm.PUSH1), 2, byte(vm.ADD), byte(vm.POP), byte(vm.STOP)}},
	})

	var nonce uint64
	// apply applies a message and returns the tally of its rows, if any.
	apply := func(to common.Address, data []byte) (*vm.OpLatencyTxRows, error) {
		msg := &Message{
			To:        &to,
			From:      testAddr,
			Nonce:     nonce,
			Value:     common.Big0,
			GasLimit:  100_000,
			GasPrice:  common.Big0,
			GasFeeCap: common.Big0,
			GasTipCap: common.Big0,
			Data:      data,
		}
		evm.Reset(NewEVMTxContext(msg), statedb)
		_, err := ApplyMessage(evm, msg, new(GasPool).AddGas(msg.GasLimit))
		if err == nil {
			nonce++
		}
		return evm.TakeOpLatencyTxRows(), err
	}

	t.Run("disabled", func(t *testing.T) {
		rows, err := apply(eoa, nil)
		require.NoError(t, err)
		require.Nil(t, rows)
	})

	opLatencyTestProfiling(t)

	data := []byte{1, 2, 3, 0}
	callGas, err := IntrinsicGas(data, nil, false, rules)
	require.NoError(t, err)
	require.Greater(t, callGas, ethparams.TxGas)

	transfer, err := apply(eoa, nil)
	require.NoError(t, err, "plain transfer")
	require.Len(t, transfer.Samples, 1, "a plain transfer runs no code")
	s, ok := opLatencyTestRow(transfer, vm.OpLatencyRow{Kind: vm.OpLatencyTxRow, Gas: ethparams.TxGas})
	require.True(t, ok)
	require.Equal(t, uint64(1), s.Count)
	require.Positive(t, s.Nanos)

	call, err := apply(contract, data)
	require.NoError(t, err, "contract call")
	s, ok = opLatencyTestRow(call, vm.OpLatencyRow{Kind: vm.OpLatencyTxRow, Flag: true, Gas: callGas})
	require.True(t, ok)
	require.Equal(t, uint64(1), s.Count)
	_, ok = opLatencyTestRow(call, vm.OpLatencyRow{Kind: vm.OpLatencyInstructionRow, Op: vm.ADD, Gas: 3})
	require.True(t, ok, "the contract's instructions are recorded per instruction")

	nonce += 5
	rows, err := apply(eoa, nil)
	require.ErrorIs(t, err, ErrNonceTooHigh)
	require.Nil(t, rows, "messages that fail a consensus check are not applied")
}

// On an EVM that splits gas cost, a transaction's row is keyed by the clock gas
// of its intrinsic gas, and the rest of the intrinsic gas is untimed.
func TestApplyMessageOpLatencySplitGasCost(t *testing.T) {
	var (
		eoa      = common.Address{'e', 'o', 'a'}
		contract = common.Address{'c', 'o', 'd', 'e'}
	)
	evm, statedb, rules := newOpLatencyTestEVM(t, params.TestChainConfig, types.GenesisAlloc{
		contract: {Code: []byte{byte(vm.PUSH1), 1, byte(vm.POP), byte(vm.STOP)}},
	})
	evm.SplitGasCost()
	opLatencyTestProfiling(t)

	data := []byte{1, 2, 3, 0}
	callGas, err := IntrinsicGas(data, nil, false, rules)
	require.NoError(t, err)
	for i, tc := range []struct {
		name     string
		to       common.Address
		data     []byte
		ranCode  bool
		gas      uint64
		clockGas uint64
	}{
		{"plain transfer", eoa, nil, false, ethparams.TxGas, parallel.IntrinsicBaseClockGas},
		{"contract call", contract, data, true, callGas, parallel.IntrinsicClockGas(callGas, 0, 0, true)},
	} {
		msg := &Message{
			To:        &tc.to,
			From:      testAddr,
			Nonce:     uint64(i),
			Value:     common.Big0,
			GasLimit:  100_000,
			GasPrice:  common.Big0,
			GasFeeCap: common.Big0,
			GasTipCap: common.Big0,
			Data:      tc.data,
		}
		evm.Reset(NewEVMTxContext(msg), statedb)
		_, err := ApplyMessage(evm, msg, new(GasPool).AddGas(msg.GasLimit))
		require.NoErrorf(t, err, "%s", tc.name)
		rows := evm.TakeOpLatencyTxRows()
		_, ok := opLatencyTestRow(rows, vm.OpLatencyRow{Kind: vm.OpLatencyTxRow, Flag: tc.ranCode, Gas: tc.clockGas})
		require.Truef(t, ok, "%s: no transaction row at the clock gas %d of its intrinsic gas %d", tc.name, tc.clockGas, tc.gas)
		require.Equalf(t, tc.gas-tc.clockGas, rows.UntimedGas, "%s: untimed gas", tc.name)
		rows.Release()
	}
}

// opLatencyTestPredicater charges a fixed gas per predicate, or fails if the
// gas is zero.
type opLatencyTestPredicater uint64

func (p opLatencyTestPredicater) PredicateGas(predicate.Predicate, precompileconfig.Rules) (uint64, error) {
	if p == 0 {
		return 0, ErrGasUintOverflow
	}
	return uint64(p), nil
}

func (opLatencyTestPredicater) VerifyPredicate(*precompileconfig.PredicateContext, predicate.Predicate) error {
	return nil
}

func TestOpLatencyPredicateGas(t *testing.T) {
	var (
		warp    = common.Address{'w', 'a', 'r', 'p'}
		broken  = common.Address{'b', 'r', 'o', 'k', 'e', 'n'}
		account = common.Address{'a', 'c', 'c', 'o', 'u', 'n', 't'}
		rules   = &extras.Rules{Predicaters: map[common.Address]precompileconfig.Predicater{
			warp:   opLatencyTestPredicater(125_000),
			broken: opLatencyTestPredicater(0),
		}}
		accessList = types.AccessList{
			{Address: warp, StorageKeys: []common.Hash{{1}}},
			{Address: account, StorageKeys: []common.Hash{{2}, {3}}},
			{Address: warp, StorageKeys: []common.Hash{{4}}},
		}
	)
	require.Equal(t, uint64(250_000), opLatencyPredicateGas(rules, accessList), "only predicates count")
	require.Zero(t, opLatencyPredicateGas(&extras.Rules{}, accessList), "without predicaters")
	require.Zero(t, opLatencyPredicateGas(rules, nil))
	require.Zero(t, opLatencyPredicateGas(rules, types.AccessList{{Address: broken}}))
}

func TestApplyMessageOpLatencyPredicates(t *testing.T) {
	config := params.Copy(params.TestChainConfig)
	params.GetExtra(&config).PrecompileUpgrades = []extras.PrecompileUpgrade{
		{Config: warpcontract.NewDefaultConfig(utils.PointerTo[uint64](0))},
	}
	evm, statedb, rules := newOpLatencyTestEVM(t, &config, types.GenesisAlloc{})
	require.True(t, params.GetRulesExtra(rules).PredicatersExist(), "Warp is enabled")

	accessList := types.AccessList{{
		Address:     warpcontract.ContractAddress,
		StorageKeys: predicate.New(opLatencyTestWarpMessage(t).Bytes()),
	}}
	intrinsicGas, err := IntrinsicGas(nil, accessList, false, rules)
	require.NoError(t, err)
	require.Greater(t, intrinsicGas, ethparams.TxGas)

	opLatencyTestProfiling(t)

	to := common.Address{'e', 'o', 'a'}
	msg := &Message{
		To:         &to,
		From:       testAddr,
		Value:      common.Big0,
		GasLimit:   1_000_000,
		GasPrice:   common.Big0,
		GasFeeCap:  common.Big0,
		GasTipCap:  common.Big0,
		AccessList: accessList,
	}
	evm.Reset(NewEVMTxContext(msg), statedb)
	_, err = ApplyMessage(evm, msg, new(GasPool).AddGas(msg.GasLimit))
	require.NoError(t, err)

	// With only the predicate in its access list, the transfer is recorded as
	// one without an access list, and the predicate's gas is kept apart.
	rows := evm.TakeOpLatencyTxRows()
	require.NotNil(t, rows)
	require.Len(t, rows.Samples, 1)
	require.Equal(t, vm.OpLatencyRow{Kind: vm.OpLatencyTxRow, Gas: ethparams.TxGas}, rows.Samples[0].Row)
	require.Equal(t, intrinsicGas-ethparams.TxGas, rows.UntimedGas)
}

// opLatencyTestWarpMessage returns a Warp message that parses, although its
// signature does not verify.
func opLatencyTestWarpMessage(t *testing.T) *avalancheWarp.Message {
	t.Helper()
	call, err := payload.NewAddressedCall(nil, []byte{1, 2, 3})
	require.NoError(t, err)
	unsigned, err := avalancheWarp.NewUnsignedMessage(constants.UnitTestID, ids.GenerateTestID(), call.Bytes())
	require.NoError(t, err)
	signer, err := localsigner.New()
	require.NoError(t, err)
	sig, err := signer.Sign(unsigned.Bytes())
	require.NoError(t, err)
	msg, err := avalancheWarp.NewMessage(unsigned, &avalancheWarp.BitSetSignature{
		Signers:   set.NewBits(0, 1).Bytes(),
		Signature: [bls.SignatureLen]byte(bls.SignatureToBytes(sig)),
	})
	require.NoError(t, err)
	return msg
}

// TestApplyMessageOpLatencyInTask checks that every message ApplyMessage is
// given, applied or not, is cut out of a parallel executor task under way on
// the same EVM: each leaves exactly one clock read in the task's sample.
func TestApplyMessageOpLatencyInTask(t *testing.T) {
	evm, statedb, _ := newOpLatencyTestEVM(t, params.TestChainConfig, types.GenesisAlloc{})
	opLatencyTestProfiling(t)
	to := common.Address{'e', 'o', 'a'}
	apply := func(nonce uint64) error {
		msg := &Message{
			To: &to, From: testAddr, Nonce: nonce, Value: common.Big0, GasLimit: 100_000,
			GasPrice: common.Big0, GasFeeCap: common.Big0, GasTipCap: common.Big0,
		}
		// As a parallel executor's worker does between transactions.
		evm.Reset(NewEVMTxContext(msg), statedb)
		_, err := ApplyMessage(evm, msg, new(GasPool).AddGas(msg.GasLimit))
		return err
	}
	task := evm.BeginOpLatencyTask()
	require.NoError(t, apply(0))
	rows := evm.TakeOpLatencyTxRows()
	require.NotNil(t, rows)
	require.ErrorIs(t, apply(5), ErrNonceTooHigh)
	require.Nil(t, evm.TakeOpLatencyTxRows(), "the message not applied is not recorded")
	task.End(vm.OpLatencyExecuteTask, 1, rows)

	s, ok := opLatencyTestRow(rows, vm.OpLatencyRow{Kind: vm.OpLatencyTaskRow, Task: vm.OpLatencyExecuteTask, Gas: 1})
	require.True(t, ok)
	require.Equal(t, uint64(1), s.Count)
	require.Equal(t, uint64(1+2), s.Reads, "one read per message, the one not applied included")
	s, ok = opLatencyTestRow(rows, vm.OpLatencyRow{Kind: vm.OpLatencyTxRow, Gas: ethparams.TxGas})
	require.True(t, ok)
	require.Equal(t, uint64(1), s.Count)
}

func TestProcessSerialOpLatencyTxRows(t *testing.T) {
	var (
		db    = rawdb.NewMemoryDatabase()
		gspec = &Genesis{
			Config:   params.TestApricotPhase5Config,
			Alloc:    types.GenesisAlloc{testAddr: {Balance: big.NewInt(2_000_000_000_000_000_000)}},
			GasLimit: ap1.GasLimit,
		}
		genesis       = gspec.ToBlock()
		engine        = dummy.NewFaker()
		blockchain, _ = NewBlockChain(db, DefaultCacheConfig, gspec, engine, vm.Config{}, common.Hash{}, false)
	)
	defer blockchain.Stop()
	statedb, err := state.New(genesis.Root(), blockchain.stateCache, blockchain.snaps)
	require.NoError(t, err)

	to := common.Address{'t', 'o'}
	block := GenerateBadBlock(genesis, engine, []*types.Transaction{
		makeTx(0, to, common.Big1, ethparams.TxGas, big.NewInt(ap0.MinGasPrice), nil),
		makeTx(1, to, common.Big1, ethparams.TxGas, big.NewInt(ap0.MinGasPrice), nil),
	}, blockchain.chainConfig)

	opLatencyTestProfiling(t)
	_, _, _, err = blockchain.processor.Process(block, genesis.Header(), statedb, blockchain.vmConfig)
	require.NoError(t, err)

	collected := vm.TakeCollectedOpLatencyTxRows()
	require.Len(t, collected, 2)
	for i, tx := range collected {
		require.Equal(t, block.NumberU64(), tx.Block)
		require.Equal(t, i, tx.Index)
		require.Len(t, tx.Rows.Samples, 1)
		s := tx.Rows.Samples[0]
		require.Equal(t, vm.OpLatencyRow{Kind: vm.OpLatencyTxRow, Gas: ethparams.TxGas}, s.Row)
		require.Equal(t, uint64(1), s.Count)
		tx.Rows.Release()
	}
}

// TestParallelRuntimeOpLatencyTxRows checks that the parallel executors'
// runtime hands each transaction's tally to the executor with its result.
func TestParallelRuntimeOpLatencyTxRows(t *testing.T) {
	var (
		gspec = &Genesis{
			Config: params.TestApricotPhase5Config,
			Alloc: types.GenesisAlloc{
				testAddr: {Balance: big.NewInt(2_000_000_000_000_000_000)},
			},
			GasLimit: ap1.GasLimit,
		}
		genesis       = gspec.ToBlock()
		engine        = dummy.NewFaker()
		blockchain, _ = NewBlockChain(rawdb.NewMemoryDatabase(), DefaultCacheConfig, gspec, engine, vm.Config{}, common.Hash{}, false)
	)
	defer blockchain.Stop()
	statedb, err := state.New(genesis.Root(), blockchain.stateCache, blockchain.snaps)
	require.NoError(t, err)
	tx := makeTx(0, common.Address{'t', 'o'}, common.Big1, ethparams.TxGas, big.NewInt(ap0.MinGasPrice), nil)
	block := GenerateBadBlock(genesis, engine, []*types.Transaction{tx}, blockchain.chainConfig)

	builder := newStateProcessorExecutorRuntimeBuilder(blockchain.chainConfig, blockchain, block, statedb, vm.Config{ParallelExecutionWorkers: 1}, parallel.NewParallelDeltaTxnState)
	rt, err := builder.NewLastWriterWinsRuntime()
	require.NoError(t, err)

	opLatencyTestProfiling(t)
	parsed, err := rt.ParseTx(0, tx)
	require.NoError(t, err)
	txState := rt.TxnStateFactory(rt.BlockState, tx.Hash(), 0, 0, parallel.COMMITTED_VERSION)
	evm, err := rt.NewWorkerEVM(0, txState)
	require.NoError(t, err)
	res, err := rt.ExecuteTx(context.Background(), 0, 0, parsed, txState, evm, block.GasLimit())
	require.NoError(t, err)
	require.NoError(t, res.Err)

	rows := res.OpLatencyRows
	require.NotNil(t, rows)
	require.Len(t, rows.Samples, 1)
	s, ok := opLatencyTestRow(rows, vm.OpLatencyRow{Kind: vm.OpLatencyTxRow, Gas: ethparams.TxGas})
	require.True(t, ok, "%+v", rows.Samples)
	require.Equal(t, uint64(1), s.Count)
	require.Nil(t, evm.TakeOpLatencyTxRows(), "the tally was handed over")
	rows.Release()
}
