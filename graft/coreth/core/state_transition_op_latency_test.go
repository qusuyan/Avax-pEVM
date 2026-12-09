// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package core

import (
	"math/big"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/consensus/dummy"
	"github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/avalanchego/graft/coreth/params/extras"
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

func TestApplyMessageOpLatency(t *testing.T) {
	var (
		eoa      = common.Address{'e', 'o', 'a'}
		contract = common.Address{'c', 'o', 'd', 'e'}
	)
	evm, statedb, rules := newOpLatencyTestEVM(t, params.TestChainConfig, types.GenesisAlloc{
		contract: {Code: []byte{byte(vm.PUSH1), 1, byte(vm.PUSH1), 2, byte(vm.ADD), byte(vm.POP), byte(vm.STOP)}},
	})

	var nonce uint64
	apply := func(to common.Address, data []byte) error {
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
		return err
	}

	t.Run("disabled", func(t *testing.T) {
		vm.ResetOpLatencyStats()
		require.NoError(t, apply(eoa, nil))
		require.Empty(t, vm.OpLatencyTxStats())
	})

	vm.ResetOpLatencyStats()
	vm.SetOpLatencyProfiling(true)
	t.Cleanup(func() {
		vm.SetOpLatencyProfiling(false)
		vm.ResetOpLatencyStats()
	})

	data := []byte{1, 2, 3, 0}
	callGas, err := IntrinsicGas(data, nil, false, rules)
	require.NoError(t, err)
	require.Greater(t, callGas, ethparams.TxGas)

	require.NoError(t, apply(eoa, nil), "plain transfer")
	require.NoError(t, apply(contract, data), "contract call")
	nonce += 5
	require.ErrorIs(t, apply(eoa, nil), ErrNonceTooHigh, "messages that fail a consensus check are not applied")

	type key struct {
		intrinsicGas uint64
		ranCode      bool
	}
	got := make(map[key]uint64)
	for _, s := range vm.OpLatencyTxStats() {
		got[key{s.IntrinsicGas, s.RanCode}] = s.Count
		require.Positive(t, s.Mean)
	}
	want := map[key]uint64{
		{ethparams.TxGas, false}: 1,
		{callGas, true}:          1,
	}
	require.Equal(t, want, got)
	require.NotEmpty(t, vm.OpLatencyStats(), "the contract's instructions are recorded per instruction")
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

	vm.ResetOpLatencyStats()
	vm.SetOpLatencyProfiling(true)
	t.Cleanup(func() {
		vm.SetOpLatencyProfiling(false)
		vm.ResetOpLatencyStats()
	})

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
	// one without an access list, and the predicate's gas is tallied apart.
	txs := vm.OpLatencyTxStats()
	require.Len(t, txs, 1)
	require.Equal(t, ethparams.TxGas, txs[0].IntrinsicGas)
	require.False(t, txs[0].RanCode)
	untimedTxs, untimedGas := vm.OpLatencyUntimedTxGas()
	require.Equal(t, uint64(1), untimedTxs)
	require.Equal(t, intrinsicGas-ethparams.TxGas, untimedGas)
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
	vm.ResetOpLatencyStats()
	vm.SetOpLatencyProfiling(true)
	t.Cleanup(func() {
		vm.SetOpLatencyProfiling(false)
		vm.ResetOpLatencyStats()
	})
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
	require.ErrorIs(t, apply(5), ErrNonceTooHigh)
	task.End(vm.OpLatencyExecuteTask, 1)

	stats := vm.OpLatencyTaskStats()
	require.Len(t, stats, 1)
	require.Equal(t, float64(1+2), stats[0].Reads, "one read per message, the one not applied included")
	txs := vm.OpLatencyTxStats()
	require.Len(t, txs, 1)
	require.Equal(t, uint64(1), txs[0].Count, "the message not applied is not recorded")
}
