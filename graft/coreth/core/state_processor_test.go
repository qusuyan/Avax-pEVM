// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.
//
// This file is a derived work, based on the go-ethereum library whose original
// notices appear below.
//
// It is distributed under a license compatible with the licensing terms of the
// original code from which it is derived.
//
// Much love to the original authors for their work.
// **********
// Copyright 2020 The go-ethereum Authors
// This file is part of the go-ethereum library.
//
// The go-ethereum library is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// The go-ethereum library is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with the go-ethereum library. If not, see <http://www.gnu.org/licenses/>.

package core

import (
	"crypto/ecdsa"
	"math/big"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/consensus"
	"github.com/ava-labs/avalanchego/graft/coreth/consensus/dummy"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/avalanchego/graft/coreth/params/extras"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/customheader"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/customtypes"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/upgrade/ap1"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/upgrade/ap3"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/upgrade/cortina"
	"github.com/ava-labs/avalanchego/upgrade"
	"github.com/ava-labs/avalanchego/utils"
	"github.com/ava-labs/avalanchego/vms/evm/acp176"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/consensus/misc/eip4844"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/crypto"
	ethparams "github.com/ava-labs/libevm/params"
	"github.com/ava-labs/libevm/trie"
	"github.com/holiman/uint256"
	"golang.org/x/crypto/sha3"
)

func u64(val uint64) *uint64 { return &val }

func TestResolveParallelTxnStateFactory(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cfg   vm.Config
		check func(t *testing.T, factory parallel.TxnStateFactory)
	}{
		{
			name: "default-delta",
			cfg:  vm.Config{},
			check: func(t *testing.T, factory parallel.TxnStateFactory) {
				t.Helper()
				if _, ok := factory(nil, common.Hash{}, 0, 0, parallel.ERROR_VERSION).(*parallel.DeltaTxnState); !ok {
					t.Fatalf("expected DeltaTxnState factory by default")
				}
			},
		},
		{
			name: "explicit-delta",
			cfg:  vm.Config{ParallelTxnStateType: parallel.TxnStateFactory(parallel.NewParallelDeltaTxnState)},
			check: func(t *testing.T, factory parallel.TxnStateFactory) {
				t.Helper()
				if _, ok := factory(nil, common.Hash{}, 0, 0, parallel.ERROR_VERSION).(*parallel.DeltaTxnState); !ok {
					t.Fatalf("expected DeltaTxnState factory for delta config")
				}
			},
		},
		{
			name: "explicit-base",
			cfg:  vm.Config{ParallelTxnStateType: parallel.TxnStateFactory(parallel.NewParallelBaseTxnState)},
			check: func(t *testing.T, factory parallel.TxnStateFactory) {
				t.Helper()
				if _, ok := factory(nil, common.Hash{}, 0, 0, parallel.ERROR_VERSION).(*parallel.BaseTxnState); !ok {
					t.Fatalf("expected BaseTxnState factory for base config")
				}
			},
		},
		{
			name: "invalid-falls-back-to-delta",
			cfg:  vm.Config{ParallelTxnStateType: 123},
			check: func(t *testing.T, factory parallel.TxnStateFactory) {
				t.Helper()
				if _, ok := factory(nil, common.Hash{}, 0, 0, parallel.ERROR_VERSION).(*parallel.DeltaTxnState); !ok {
					t.Fatalf("expected DeltaTxnState fallback for invalid config")
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.check(t, resolveParallelTxnStateFactory(tc.cfg))
		})
	}
}

func TestResolveParallelExecutionFactory(t *testing.T) {
	if got := resolveParallelExecutionFactory(vm.Config{}); got != nil {
		t.Fatalf("expected nil executor factory by default")
	}
	if got := resolveParallelExecutionFactory(vm.Config{ParallelExecutionType: 123}); got != nil {
		t.Fatalf("expected nil executor factory for invalid type")
	}
	factory := blockexecutor.Factory(blockexecutor.NewSequentialValidateExecutorFactory)
	if got := resolveParallelExecutionFactory(vm.Config{ParallelExecutionType: factory}); got == nil {
		t.Fatalf("expected configured executor factory to be returned")
	}
}

func TestStateProcessorErrors(t *testing.T) {
	testStateProcessorErrors(t, blockexecutor.NewSequentialExecutorFactory)
}

func TestStateProcessorErrorsParallel(t *testing.T) {
	testStateProcessorErrors(t, blockexecutor.NewSequentialValidateExecutorFactory)
}

// TestStateProcessorErrors tests the output from the 'core' errors
// as defined in core/error.go. These errors are generated when the
// blockchain imports bad blocks, meaning blocks which have valid headers but
// contain invalid transactions
func testStateProcessorErrors(t *testing.T, executorFactory blockexecutor.Factory) {
	cpcfg := *params.TestChainConfig
	config := &cpcfg
	config.ShanghaiTime = u64(0)
	config.CancunTime = u64(0)

	var (
		signer  = types.LatestSigner(config)
		key1, _ = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	)
	var makeTx = func(key *ecdsa.PrivateKey, nonce uint64, to common.Address, amount *big.Int, gasLimit uint64, gasPrice *big.Int, data []byte) *types.Transaction {
		tx, _ := types.SignTx(types.NewTransaction(nonce, to, amount, gasLimit, gasPrice, data), signer, key)
		return tx
	}
	var mkDynamicTx = func(nonce uint64, to common.Address, gasLimit uint64, gasTipCap, gasFeeCap *big.Int) *types.Transaction {
		tx, _ := types.SignTx(types.NewTx(&types.DynamicFeeTx{
			Nonce:     nonce,
			GasTipCap: gasTipCap,
			GasFeeCap: gasFeeCap,
			Gas:       gasLimit,
			To:        &to,
			Value:     big.NewInt(0),
		}), signer, key1)
		return tx
	}
	var mkDynamicCreationTx = func(nonce uint64, gasLimit uint64, gasTipCap, gasFeeCap *big.Int, data []byte) *types.Transaction {
		tx, _ := types.SignTx(types.NewTx(&types.DynamicFeeTx{
			Nonce:     nonce,
			GasTipCap: gasTipCap,
			GasFeeCap: gasFeeCap,
			Gas:       gasLimit,
			Value:     big.NewInt(0),
			Data:      data,
		}), signer, key1)
		return tx
	}
	var mkBlobTx = func(nonce uint64, to common.Address, gasLimit uint64, gasTipCap, gasFeeCap, blobGasFeeCap *big.Int, hashes []common.Hash) *types.Transaction {
		tx, err := types.SignTx(types.NewTx(&types.BlobTx{
			Nonce:      nonce,
			GasTipCap:  uint256.MustFromBig(gasTipCap),
			GasFeeCap:  uint256.MustFromBig(gasFeeCap),
			Gas:        gasLimit,
			To:         to,
			BlobHashes: hashes,
			BlobFeeCap: uint256.MustFromBig(blobGasFeeCap),
			Value:      new(uint256.Int),
		}), signer, key1)
		if err != nil {
			t.Fatal(err)
		}
		return tx
	}

	{ // Tests against a 'recent' chain definition
		var (
			db    = rawdb.NewMemoryDatabase()
			gspec = &Genesis{
				Config:    config,
				Timestamp: uint64(upgrade.InitiallyActiveTime.Unix()),
				Alloc: types.GenesisAlloc{
					common.HexToAddress("0x71562b71999873DB5b286dF957af199Ec94617F7"): types.Account{
						Balance: big.NewInt(4000000000000000000), // 4 ether
						Nonce:   0,
					},
				},
				GasLimit: cortina.GasLimit,
			}
			// FullFaker used to skip header verification that enforces no blobs.
			blockchain, _  = NewBlockChain(db, DefaultCacheConfig, gspec, dummy.NewFullFaker(), vm.Config{ParallelExecutionType: executorFactory}, common.Hash{}, false)
			tooBigInitCode = [ethparams.MaxInitCodeSize + 1]byte{}
		)

		defer blockchain.Stop()
		bigNumber := new(big.Int).SetBytes(common.MaxHash.Bytes())
		tooBigNumber := new(big.Int).Set(bigNumber)
		tooBigNumber.Add(tooBigNumber, common.Big1)
		for i, tt := range []struct {
			txs  []*types.Transaction
			want string
		}{
			{ // ErrNonceTooLow
				txs: []*types.Transaction{
					makeTx(key1, 0, common.Address{}, big.NewInt(0), ethparams.TxGas, big.NewInt(225000000000), nil),
					makeTx(key1, 0, common.Address{}, big.NewInt(0), ethparams.TxGas, big.NewInt(225000000000), nil),
				},
				want: "could not apply tx 1 [0x734d821c990099c6ae42d78072aadd3931c35328cf03ef4cf5b2a4ac9c398522]: nonce too low: address 0x71562b71999873DB5b286dF957af199Ec94617F7, tx: 0 state: 1",
			},
			{ // ErrNonceTooHigh
				txs: []*types.Transaction{
					makeTx(key1, 100, common.Address{}, big.NewInt(0), ethparams.TxGas, big.NewInt(225000000000), nil),
				},
				want: "could not apply tx 0 [0x0df36254cfbef8ed6961b38fc68aecc777177166144c8a56bc8919e23a559bf4]: nonce too high: address 0x71562b71999873DB5b286dF957af199Ec94617F7, tx: 100 state: 0",
			},
			{ // ErrGasLimitReached
				txs: []*types.Transaction{
					// This test was modified to account for ACP-176 gas limits
					makeTx(key1, 0, common.Address{}, big.NewInt(0), acp176.MinMaxCapacity+1, big.NewInt(acp176.MinGasPrice), nil),
				},
				want: "could not apply tx 0 [0x4f00ab42b2bc8edf569d373901fe684edb8c18e19bee728b79cdddd6b4e63177]: gas limit reached",
			},
			{ // ErrInsufficientFundsForTransfer
				txs: []*types.Transaction{
					makeTx(key1, 0, common.Address{}, big.NewInt(4000000000000000000), ethparams.TxGas, big.NewInt(225000000000), nil),
				},
				want: "could not apply tx 0 [0x1632f2bffcce84a5c91dd8ab2016128fccdbcfbe0485d2c67457e1c793c72a4b]: insufficient funds for gas * price + value: address 0x71562b71999873DB5b286dF957af199Ec94617F7 have 4000000000000000000 want 4004725000000000000",
			},
			{ // ErrInsufficientFunds
				txs: []*types.Transaction{
					makeTx(key1, 0, common.Address{}, big.NewInt(0), ethparams.TxGas, big.NewInt(900000000000000000), nil),
				},
				want: "could not apply tx 0 [0x4a69690c4b0cd85e64d0d9ea06302455b01e10a83db964d60281739752003440]: insufficient funds for gas * price + value: address 0x71562b71999873DB5b286dF957af199Ec94617F7 have 4000000000000000000 want 18900000000000000000000",
			},
			// ErrGasUintOverflow
			// One missing 'core' error is ErrGasUintOverflow: "gas uint64 overflow",
			// In order to trigger that one, we'd have to allocate a _huge_ chunk of data, such that the
			// multiplication len(data) +gas_per_byte overflows uint64. Not testable at the moment
			{ // ErrIntrinsicGas
				txs: []*types.Transaction{
					makeTx(key1, 0, common.Address{}, big.NewInt(0), ethparams.TxGas-1000, big.NewInt(225000000000), nil),
				},
				want: "could not apply tx 0 [0x2fc3e3b5cc26917d413e26983fe189475f47d4f0757e32aaa5561fcb9c9dc432]: intrinsic gas too low: have 20000, want 21000",
			},
			{ // ErrGasLimitReached
				txs: []*types.Transaction{
					// This test was modified to account for ACP-176 gas limits
					makeTx(key1, 0, common.Address{}, big.NewInt(0), acp176.MinMaxCapacity+2, big.NewInt(acp176.MinGasPrice), nil),
				},
				want: "could not apply tx 0 [0x9da57d36a7f40c149e210ac6f0e6291c81ae5febb99b992a218b682a45a1076e]: gas limit reached",
			},
			{ // ErrFeeCapTooLow
				txs: []*types.Transaction{
					mkDynamicTx(0, common.Address{}, ethparams.TxGas, big.NewInt(0), big.NewInt(0)),
				},
				want: "could not apply tx 0 [0xc4ab868fef0c82ae0387b742aee87907f2d0fc528fc6ea0a021459fb0fc4a4a8]: max fee per gas less than block base fee: address 0x71562b71999873DB5b286dF957af199Ec94617F7, maxFeePerGas: 0, baseFee: 1",
			},
			{ // ErrTipVeryHigh
				txs: []*types.Transaction{
					mkDynamicTx(0, common.Address{}, ethparams.TxGas, tooBigNumber, big.NewInt(1)),
				},
				want: "could not apply tx 0 [0x15b8391b9981f266b32f3ab7da564bbeb3d6c21628364ea9b32a21139f89f712]: max priority fee per gas higher than 2^256-1: address 0x71562b71999873DB5b286dF957af199Ec94617F7, maxPriorityFeePerGas bit length: 257",
			},
			{ // ErrFeeCapVeryHigh
				txs: []*types.Transaction{
					mkDynamicTx(0, common.Address{}, ethparams.TxGas, big.NewInt(1), tooBigNumber),
				},
				want: "could not apply tx 0 [0x48bc299b83fdb345c57478f239e89814bb3063eb4e4b49f3b6057a69255c16bd]: max fee per gas higher than 2^256-1: address 0x71562b71999873DB5b286dF957af199Ec94617F7, maxFeePerGas bit length: 257",
			},
			{ // ErrTipAboveFeeCap
				txs: []*types.Transaction{
					mkDynamicTx(0, common.Address{}, ethparams.TxGas, big.NewInt(2), big.NewInt(1)),
				},
				want: "could not apply tx 0 [0xf987a31ff0c71895780a7612f965a0c8b056deb54e020bb44fa478092f14c9b4]: max priority fee per gas higher than max fee per gas: address 0x71562b71999873DB5b286dF957af199Ec94617F7, maxPriorityFeePerGas: 2, maxFeePerGas: 1",
			},
			{ // ErrInsufficientFunds
				// Available balance:           1000000000000000000
				// Effective cost:                   18375000021000
				// FeeCap * gas:                1050000000000000000
				// This test is designed to have the effective cost be covered by the balance, but
				// the extended requirement on FeeCap*gas < balance to fail
				txs: []*types.Transaction{
					mkDynamicTx(0, common.Address{}, ethparams.TxGas, big.NewInt(1), big.NewInt(200000000000000)),
				},
				want: "could not apply tx 0 [0xa3840aa3cad37eec8607b9f4846813d4a80e70b462a793fa21f64138156f849b]: insufficient funds for gas * price + value: address 0x71562b71999873DB5b286dF957af199Ec94617F7 have 4000000000000000000 want 4200000000000000000",
			},
			{ // Another ErrInsufficientFunds, this one to ensure that feecap/tip of max u256 is allowed
				txs: []*types.Transaction{
					mkDynamicTx(0, common.Address{}, ethparams.TxGas, bigNumber, bigNumber),
				},
				want: "could not apply tx 0 [0xd82a0c2519acfeac9a948258c47e784acd20651d9d80f9a1c67b4137651c3a24]: insufficient funds for gas * price + value: address 0x71562b71999873DB5b286dF957af199Ec94617F7 required balance exceeds 256 bits",
			},
			{ // ErrMaxInitCodeSizeExceeded
				txs: []*types.Transaction{
					mkDynamicCreationTx(0, 500000, common.Big0, big.NewInt(ap3.InitialBaseFee), tooBigInitCode[:]),
				},
				want: "could not apply tx 0 [0x18a05f40f29ff16d5287f6f88b21c9f3c7fbc268f707251144996294552c4cd6]: max initcode size exceeded: code size 49153 limit 49152",
			},
			{ // ErrIntrinsicGas: Not enough gas to cover init code
				txs: []*types.Transaction{
					mkDynamicCreationTx(0, 54299, common.Big0, big.NewInt(ap3.InitialBaseFee), make([]byte, 320)),
				},
				want: "could not apply tx 0 [0x849278f616d51ab56bba399551317213ce7a10e4d9cbc3d14bb663e50cb7ab99]: intrinsic gas too low: have 54299, want 54300",
			},
			{ // ErrBlobFeeCapTooLow
				txs: []*types.Transaction{
					mkBlobTx(0, common.Address{}, ethparams.TxGas, big.NewInt(1), big.NewInt(1), big.NewInt(0), []common.Hash{(common.Hash{1})}),
				},
				want: "could not apply tx 0 [0x6c11015985ce82db691d7b2d017acda296db88b811c3c60dc71449c76256c716]: max fee per blob gas less than block blob gas fee: address 0x71562b71999873DB5b286dF957af199Ec94617F7 blobGasFeeCap: 0, blobBaseFee: 1",
			},
		} {
			// FullFaker used to skip header verification that enforces no blobs.
			block := GenerateBadBlock(gspec.ToBlock(), dummy.NewFullFaker(), tt.txs, gspec.Config)
			_, err := blockchain.InsertChain(types.Blocks{block})
			if err == nil {
				t.Fatal("block imported without errors")
			}
			if have, want := err.Error(), tt.want; have != want {
				t.Errorf("test %d:\nhave \"%v\"\nwant \"%v\"\n", i, have, want)
			}
		}
	}

	// ErrTxTypeNotSupported, For this, we need an older chain
	{
		var (
			db    = rawdb.NewMemoryDatabase()
			gspec = &Genesis{
				Config: params.WithExtra(
					&params.ChainConfig{
						ChainID:             big.NewInt(1),
						HomesteadBlock:      big.NewInt(0),
						EIP150Block:         big.NewInt(0),
						EIP155Block:         big.NewInt(0),
						EIP158Block:         big.NewInt(0),
						ByzantiumBlock:      big.NewInt(0),
						ConstantinopleBlock: big.NewInt(0),
						PetersburgBlock:     big.NewInt(0),
						IstanbulBlock:       big.NewInt(0),
						MuirGlacierBlock:    big.NewInt(0),
					},
					&extras.ChainConfig{
						NetworkUpgrades: extras.NetworkUpgrades{
							ApricotPhase1BlockTimestamp: utils.PointerTo[uint64](0),
							ApricotPhase2BlockTimestamp: utils.PointerTo[uint64](0),
						},
					},
				),
				Alloc: types.GenesisAlloc{
					common.HexToAddress("0x71562b71999873DB5b286dF957af199Ec94617F7"): types.Account{
						Balance: big.NewInt(1000000000000000000), // 1 ether
						Nonce:   0,
					},
				},
				GasLimit: ap1.GasLimit,
			}
			blockchain, _ = NewBlockChain(db, DefaultCacheConfig, gspec, dummy.NewCoinbaseFaker(), vm.Config{ParallelExecutionType: executorFactory}, common.Hash{}, false)
		)
		defer blockchain.Stop()
		for i, tt := range []struct {
			txs  []*types.Transaction
			want string
		}{
			{ // ErrTxTypeNotSupported
				txs: []*types.Transaction{
					mkDynamicTx(0, common.Address{}, ethparams.TxGas-1000, big.NewInt(0), big.NewInt(0)),
				},
				want: "could not apply tx 0 [0x88626ac0d53cb65308f2416103c62bb1f18b805573d4f96a3640bbbfff13c14f]: transaction type not supported",
			},
		} {
			block := GenerateBadBlock(gspec.ToBlock(), dummy.NewCoinbaseFaker(), tt.txs, gspec.Config)
			_, err := blockchain.InsertChain(types.Blocks{block})
			if err == nil {
				t.Fatal("block imported without errors")
			}
			if have, want := err.Error(), tt.want; have != want {
				t.Errorf("test %d:\nhave \"%v\"\nwant \"%v\"\n", i, have, want)
			}
		}
	}

	// ErrSenderNoEOA, for this we need the sender to have contract code
	{
		var (
			db    = rawdb.NewMemoryDatabase()
			gspec = &Genesis{
				Config: config,
				Alloc: types.GenesisAlloc{
					common.HexToAddress("0x71562b71999873DB5b286dF957af199Ec94617F7"): types.Account{
						Balance: big.NewInt(1000000000000000000), // 1 ether
						Nonce:   0,
						Code:    common.FromHex("0xB0B0FACE"),
					},
				},
				GasLimit: cortina.GasLimit,
			}
			blockchain, _ = NewBlockChain(db, DefaultCacheConfig, gspec, dummy.NewCoinbaseFaker(), vm.Config{ParallelExecutionType: executorFactory}, common.Hash{}, false)
		)
		defer blockchain.Stop()
		for i, tt := range []struct {
			txs  []*types.Transaction
			want string
		}{
			{ // ErrSenderNoEOA
				txs: []*types.Transaction{
					mkDynamicTx(0, common.Address{}, ethparams.TxGas-1000, big.NewInt(0), big.NewInt(0)),
				},
				want: "could not apply tx 0 [0x88626ac0d53cb65308f2416103c62bb1f18b805573d4f96a3640bbbfff13c14f]: sender not an eoa: address 0x71562b71999873DB5b286dF957af199Ec94617F7, codehash: 0x9280914443471259d4570a8661015ae4a5b80186dbc619658fb494bebc3da3d1",
			},
		} {
			block := GenerateBadBlock(gspec.ToBlock(), dummy.NewCoinbaseFaker(), tt.txs, gspec.Config)
			_, err := blockchain.InsertChain(types.Blocks{block})
			if err == nil {
				t.Fatal("block imported without errors")
			}
			if have, want := err.Error(), tt.want; have != want {
				t.Errorf("test %d:\nhave \"%v\"\nwant \"%v\"\n", i, have, want)
			}
		}
	}
}

// GenerateBadBlock constructs a "block" which contains the transactions. The transactions are not expected to be
// valid, and no proper post-state can be made. But from the perspective of the blockchain, the block is sufficiently
// valid to be considered for import:
// - valid pow (fake), ancestry, difficulty, gaslimit etc
func GenerateBadBlock(parent *types.Block, engine consensus.Engine, txs types.Transactions, config *params.ChainConfig) *types.Block {
	fakeChainReader := newChainMaker(nil, config, engine)
	configExtra := params.GetExtra(config)
	gap := uint64(10) // 10 seconds
	time := parent.Time() + gap
	timeMS := customtypes.HeaderTimeMilliseconds(parent.Header()) + gap*1000
	gasLimit, _ := customheader.GasLimit(configExtra, parent.Header(), timeMS)
	baseFee, _ := customheader.BaseFee(configExtra, parent.Header(), timeMS)
	header := &types.Header{
		ParentHash: parent.Hash(),
		Coinbase:   parent.Coinbase(),
		Difficulty: engine.CalcDifficulty(fakeChainReader, parent.Time()+10, &types.Header{
			Number:     parent.Number(),
			Time:       parent.Time(),
			Difficulty: parent.Difficulty(),
			UncleHash:  parent.UncleHash(),
		}),
		GasLimit:  gasLimit,
		Number:    new(big.Int).Add(parent.Number(), common.Big1),
		Time:      time,
		UncleHash: types.EmptyUncleHash,
		BaseFee:   baseFee,
	}
	if configExtra.IsGranite(header.Time) {
		headerExtra := customtypes.GetHeaderExtra(header)
		headerExtra.TimeMilliseconds = utils.PointerTo(timeMS)
	}
	if configExtra.IsApricotPhase4(header.Time) {
		headerExtra := customtypes.GetHeaderExtra(header)
		headerExtra.BlockGasCost = big.NewInt(0)
		headerExtra.ExtDataGasUsed = big.NewInt(0)
	}
	var receipts []*types.Receipt
	// The post-state result doesn't need to be correct (this is a bad block), but we do need something there
	// Preferably something unique. So let's use a combo of blocknum + txhash
	hasher := sha3.NewLegacyKeccak256()
	hasher.Write(header.Number.Bytes())
	var cumulativeGas uint64
	var nBlobs int
	for _, tx := range txs {
		txh := tx.Hash()
		hasher.Write(txh[:])
		receipt := types.NewReceipt(nil, false, cumulativeGas+tx.Gas())
		receipt.TxHash = tx.Hash()
		receipt.GasUsed = tx.Gas()
		receipts = append(receipts, receipt)
		cumulativeGas += tx.Gas()
		nBlobs += len(tx.BlobHashes())
	}
	header.Extra, _ = customheader.ExtraPrefix(configExtra, parent.Header(), header, nil)
	header.Root = common.BytesToHash(hasher.Sum(nil))
	if config.IsCancun(header.Number, header.Time) {
		var pExcess, pUsed = uint64(0), uint64(0)
		if parent.ExcessBlobGas() != nil {
			pExcess = *parent.ExcessBlobGas()
			pUsed = *parent.BlobGasUsed()
		}
		excess := eip4844.CalcExcessBlobGas(pExcess, pUsed)
		used := uint64(nBlobs * ethparams.BlobTxBlobGasPerBlob)
		header.ExcessBlobGas = &excess
		header.BlobGasUsed = &used

		header.ParentBeaconRoot = new(common.Hash)
	}

	// Assemble and return the final block for sealing
	return types.NewBlock(header, txs, nil, receipts, trie.NewStackTrie(nil))
}

// TestParallelExecutorsMatchSequentialEndToEnd generates a conflict-heavy
// chain with the serial pipeline and re-executes it through the full
// production path (NewBlockChain -> InsertChain -> Process) under each
// parallel executor configuration. Successful insertion is itself the
// equivalence proof: ValidateState checks the state root, receipts root,
// bloom, and used gas of every block against the serially-generated
// headers. Receipts and logs are additionally compared field by field.
//
// The workload maximizes scheduler stress: every sender calls a counter
// contract that read-modify-writes the same storage slot (real EVM
// SLOAD/ADD/SSTORE conflicts), pays into one hot EOA (balance conflicts),
// transfers to the next sender (nonce/balance chains), and one block
// includes a contract creation.
func TestParallelExecutorsMatchSequentialEndToEnd(t *testing.T) {
	cpcfg := *params.TestChainConfig
	config := &cpcfg
	config.ShanghaiTime = u64(0)
	config.CancunTime = u64(0)

	var (
		signer   = types.LatestSigner(config)
		keyHexes = []string{
			"b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291",
			"8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a",
			"49a7b37aa6f6645917e7b807e9d1c00d4fa71f18343b0d4122a4d2df64dd6fee",
			"c87509a1c067bbde78beb793e6fa76530b6382a4c0241e5e4a9ec0a0f44dc0d3",
		}
		keys  []*ecdsa.PrivateKey
		addrs []common.Address
	)
	for _, hex := range keyHexes {
		key, err := crypto.HexToECDSA(hex)
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
		addrs = append(addrs, crypto.PubkeyToAddress(key.PublicKey))
	}

	var (
		// Counter contract: SLOAD slot0, +1, SSTORE slot0 — every call is a
		// read-modify-write of the same slot.
		counterAddr = common.HexToAddress("0x00000000000000000000000000000000000C0FfE")
		counterCode = []byte{0x60, 0x00, 0x54, 0x60, 0x01, 0x01, 0x60, 0x00, 0x55, 0x00}
		hotEOA      = common.HexToAddress("0x0000000000000000000000000000000000000B0b")
		gasPrice    = big.NewInt(225000000000)
	)

	alloc := types.GenesisAlloc{
		counterAddr: types.Account{Code: counterCode, Balance: big.NewInt(1), Nonce: 1},
	}
	for _, addr := range addrs {
		alloc[addr] = types.Account{Balance: big.NewInt(4000000000000000000)}
	}
	gspec := &Genesis{
		Config:    config,
		Timestamp: uint64(upgrade.InitiallyActiveTime.Unix()),
		Alloc:     alloc,
		GasLimit:  cortina.GasLimit,
	}

	mkTx := func(key *ecdsa.PrivateKey, nonce uint64, to common.Address, amount *big.Int, gasLimit uint64, data []byte) *types.Transaction {
		tx, err := types.SignTx(types.NewTransaction(nonce, to, amount, gasLimit, gasPrice, data), signer, key)
		if err != nil {
			t.Fatal(err)
		}
		return tx
	}

	const numBlocks = 3
	engine := dummy.NewCoinbaseFaker()
	_, blocks, _, err := GenerateChainWithGenesis(gspec, engine, numBlocks, 10, func(i int, gen *BlockGen) {
		for k, key := range keys {
			addr := addrs[k]
			// Read-modify-write conflict on the shared counter slot.
			gen.AddTx(mkTx(key, gen.TxNonce(addr), counterAddr, big.NewInt(0), 60_000, nil))
			// Hot-EOA balance conflict.
			gen.AddTx(mkTx(key, gen.TxNonce(addr), hotEOA, big.NewInt(int64(1000+10*k+i)), ethparams.TxGas, nil))
			// Cross-sender transfer (nonce/balance chains between senders).
			gen.AddTx(mkTx(key, gen.TxNonce(addr), addrs[(k+1)%len(addrs)], big.NewInt(1), ethparams.TxGas, nil))
		}
		if i == 1 {
			// One contract creation mid-chain (returns an empty runtime).
			tx, err := types.SignTx(types.NewContractCreation(gen.TxNonce(addrs[0]), big.NewInt(0), 100_000, gasPrice, []byte{0x60, 0x00, 0x60, 0x00, 0xf3}), signer, keys[0])
			if err != nil {
				t.Fatal(err)
			}
			gen.AddTx(tx)
		}
	})
	if err != nil {
		t.Fatal(err)
	}

	insertAll := func(t *testing.T, cfg vm.Config) *BlockChain {
		t.Helper()
		chain, err := NewBlockChain(rawdb.NewMemoryDatabase(), DefaultCacheConfig, gspec, engine, cfg, common.Hash{}, false)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := chain.InsertChain(blocks); err != nil {
			t.Fatalf("insert with %T failed: %v", cfg.ParallelExecutionType, err)
		}
		return chain
	}

	// Serial reference. Also sanity-check that the conflicts were real: the
	// counter must have been bumped once per sender per block.
	reference := insertAll(t, vm.Config{})
	defer reference.Stop()
	refState, err := reference.State()
	if err != nil {
		t.Fatal(err)
	}
	wantCounter := common.BigToHash(big.NewInt(int64(numBlocks * len(keys))))
	if got := refState.GetState(counterAddr, common.Hash{}); got != wantCounter {
		t.Fatalf("counter slot = %v, want %v — the workload is not exercising conflicts", got, wantCounter)
	}

	for _, tc := range []struct {
		name string
		cfg  vm.Config
	}{
		{"deterministic-block-stm/delta/workers=1", vm.Config{ParallelExecutionType: blockexecutor.Factory(blockexecutor.NewDeterministicBlockSTMExecutorFactory), ParallelExecutionWorkers: 1}},
		{"deterministic-block-stm/delta/workers=2", vm.Config{ParallelExecutionType: blockexecutor.Factory(blockexecutor.NewDeterministicBlockSTMExecutorFactory), ParallelExecutionWorkers: 2}},
		{"deterministic-block-stm/delta/workers=4", vm.Config{ParallelExecutionType: blockexecutor.Factory(blockexecutor.NewDeterministicBlockSTMExecutorFactory), ParallelExecutionWorkers: 4}},
		{"deterministic-block-stm/base/workers=4", vm.Config{
			ParallelExecutionType:    blockexecutor.Factory(blockexecutor.NewDeterministicBlockSTMExecutorFactory),
			ParallelTxnStateType:     parallel.TxnStateFactory(parallel.NewParallelBaseTxnState),
			ParallelExecutionWorkers: 4,
		}},
		// Cross-checks: the pre-existing parallel executors over the same blocks.
		{"block-stm/delta/workers=4", vm.Config{ParallelExecutionType: blockexecutor.Factory(blockexecutor.NewBlockSTMExecutorFactory), ParallelExecutionWorkers: 4}},
		{"sequential-validate/workers=4", vm.Config{ParallelExecutionType: blockexecutor.Factory(blockexecutor.NewSequentialValidateExecutorFactory), ParallelExecutionWorkers: 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// InsertChain re-executes every block through Process with this
			// executor and validates state root, receipts root, bloom, and
			// used gas against the serially-generated headers.
			chain := insertAll(t, tc.cfg)
			defer chain.Stop()

			// Belt and braces: compare receipts and logs field by field.
			for _, block := range blocks {
				want := reference.GetReceiptsByHash(block.Hash())
				got := chain.GetReceiptsByHash(block.Hash())
				if len(want) != len(got) {
					t.Fatalf("block %d receipt count: want %d got %d", block.NumberU64(), len(want), len(got))
				}
				for i := range want {
					if want[i].Status != got[i].Status ||
						want[i].GasUsed != got[i].GasUsed ||
						want[i].CumulativeGasUsed != got[i].CumulativeGasUsed ||
						want[i].Bloom != got[i].Bloom ||
						len(want[i].Logs) != len(got[i].Logs) {
						t.Fatalf("block %d receipt %d diverged:\nwant %+v\ngot  %+v", block.NumberU64(), i, want[i], got[i])
					}
				}
			}
		})
	}
}

// TestParallelExecutorsMatchSequentialOnRecreatedContract re-executes, under
// each parallel executor, a block in which a factory deploys a contract with
// CREATE2 whose init code writes a slot and self-destructs (so EIP-6780
// deletes the contract), deploys it again at the same address with the same
// init code, which this time leaves the slot alone, and then calls it. The
// contract's runtime code copies the slot into another slot. The slot is zero
// after the second deployment, so an executor whose store resolved it to the
// destroyed contract's value would write that value, spend more gas, and
// fail InsertChain's state-root and gas checks.
func TestParallelExecutorsMatchSequentialOnRecreatedContract(t *testing.T) {
	cpcfg := *params.TestChainConfig
	config := &cpcfg
	config.ShanghaiTime = u64(0)
	config.CancunTime = u64(0)

	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	if err != nil {
		t.Fatal(err)
	}
	var (
		sender   = crypto.PubkeyToAddress(key.PublicKey)
		signer   = types.LatestSigner(config)
		gasPrice = big.NewInt(225000000000)
		factory  = common.HexToAddress("0x000000000000000000000000000000000000FAC7")
		// CREATE2(CALLVALUE, 0, CALLDATASIZE, salt 0) of the calldata, which
		// CALLDATACOPY puts in memory first.
		factoryCode = []byte{
			0x36, 0x60, 0x00, 0x60, 0x00, 0x37, // CALLDATACOPY(0, 0, CALLDATASIZE)
			0x60, 0x00, 0x36, 0x60, 0x00, 0x34, 0xf5, // CREATE2(CALLVALUE, 0, CALLDATASIZE, 0)
			0x50, 0x00, // POP, STOP
		}
		// SSTORE(1, SLOAD(7)).
		runtimeCode = []byte{0x60, 0x07, 0x54, 0x60, 0x01, 0x55, 0x00}
		// With a non-zero endowment: SSTORE(7, 0xaa) and SELFDESTRUCT to the
		// caller. Otherwise: return runtimeCode, which follows at offset 24.
		initCode = append([]byte{
			0x34, 0x60, 0x10, 0x57, // JUMPI(16, CALLVALUE)
			0x60, 0x07, 0x60, 0x18, 0x60, 0x00, 0x39, // CODECOPY(0, 24, 7)
			0x60, 0x07, 0x60, 0x00, 0xf3, // RETURN(0, 7)
			0x5b,                         // 16: JUMPDEST
			0x60, 0xaa, 0x60, 0x07, 0x55, // SSTORE(7, 0xaa)
			0x33, 0xff, // SELFDESTRUCT(CALLER)
		}, runtimeCode...)
		contract = crypto.CreateAddress2(factory, [32]byte{}, crypto.Keccak256(initCode))
	)
	gspec := &Genesis{
		Config:    config,
		Timestamp: uint64(upgrade.InitiallyActiveTime.Unix()),
		Alloc: types.GenesisAlloc{
			factory: types.Account{Code: factoryCode, Nonce: 1},
			sender:  types.Account{Balance: big.NewInt(4000000000000000000)},
		},
		GasLimit: cortina.GasLimit,
	}
	mkTx := func(nonce uint64, to common.Address, value int64, gasLimit uint64, data []byte) *types.Transaction {
		tx, err := types.SignTx(types.NewTransaction(nonce, to, big.NewInt(value), gasLimit, gasPrice, data), signer, key)
		if err != nil {
			t.Fatal(err)
		}
		return tx
	}
	engine := dummy.NewCoinbaseFaker()
	_, blocks, _, err := GenerateChainWithGenesis(gspec, engine, 1, 10, func(_ int, gen *BlockGen) {
		gen.AddTx(mkTx(gen.TxNonce(sender), factory, 1, 300_000, initCode)) // deploy, write, destruct
		gen.AddTx(mkTx(gen.TxNonce(sender), factory, 0, 300_000, initCode)) // deploy again
		gen.AddTx(mkTx(gen.TxNonce(sender), contract, 0, 100_000, nil))     // copy slot 7 to slot 1
	})
	if err != nil {
		t.Fatal(err)
	}

	insertAll := func(t *testing.T, cfg vm.Config) *BlockChain {
		t.Helper()
		chain, err := NewBlockChain(rawdb.NewMemoryDatabase(), DefaultCacheConfig, gspec, engine, cfg, common.Hash{}, false)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := chain.InsertChain(blocks); err != nil {
			chain.Stop()
			t.Fatalf("insert failed: %v", err)
		}
		return chain
	}

	// Serial reference; check that the scenario played out as intended.
	reference := insertAll(t, vm.Config{})
	defer reference.Stop()
	refState, err := reference.State()
	if err != nil {
		t.Fatal(err)
	}
	if got := refState.GetCode(contract); string(got) != string(runtimeCode) {
		t.Fatalf("contract code = %x, want the runtime code %x: the second deployment did not happen", got, runtimeCode)
	}
	for _, slot := range []common.Hash{common.BigToHash(big.NewInt(7)), common.BigToHash(big.NewInt(1))} {
		if got := refState.GetState(contract, slot); got != (common.Hash{}) {
			t.Fatalf("reference slot %v = %v, want zero", slot, got)
		}
	}
	for _, receipt := range reference.GetReceiptsByHash(blocks[0].Hash()) {
		if receipt.Status != types.ReceiptStatusSuccessful {
			t.Fatalf("reference receipt %d failed", receipt.TransactionIndex)
		}
	}

	for _, tc := range []struct {
		name string
		cfg  vm.Config
	}{
		{"sequential", vm.Config{ParallelExecutionType: blockexecutor.Factory(blockexecutor.NewSequentialExecutorFactory)}},
		{"sequential-validate/workers=4", vm.Config{ParallelExecutionType: blockexecutor.Factory(blockexecutor.NewSequentialValidateExecutorFactory), ParallelExecutionWorkers: 4}},
		{"block-stm/delta/workers=4", vm.Config{ParallelExecutionType: blockexecutor.Factory(blockexecutor.NewBlockSTMExecutorFactory), ParallelExecutionWorkers: 4}},
		{"deterministic/delta/workers=4", vm.Config{ParallelExecutionType: blockexecutor.Factory(blockexecutor.NewDeterministicExecutorFactory), ParallelExecutionWorkers: 4}},
		{"deterministic-block-stm/delta/workers=1", vm.Config{ParallelExecutionType: blockexecutor.Factory(blockexecutor.NewDeterministicBlockSTMExecutorFactory), ParallelExecutionWorkers: 1}},
		{"deterministic-block-stm/delta/workers=4", vm.Config{ParallelExecutionType: blockexecutor.Factory(blockexecutor.NewDeterministicBlockSTMExecutorFactory), ParallelExecutionWorkers: 4}},
		{"deterministic-block-stm/base/workers=4", vm.Config{
			ParallelExecutionType:    blockexecutor.Factory(blockexecutor.NewDeterministicBlockSTMExecutorFactory),
			ParallelTxnStateType:     parallel.TxnStateFactory(parallel.NewParallelBaseTxnState),
			ParallelExecutionWorkers: 4,
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chain := insertAll(t, tc.cfg)
			chain.Stop()
		})
	}
}
