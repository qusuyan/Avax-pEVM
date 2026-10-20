// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package core

import (
	"fmt"
	"strings"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/consensus"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
)

// accessSetTxnState is what the oracle needs from a TxnState: the recorded
// read and write sets (both BaseTxnState and DeltaTxnState provide them).
type accessSetTxnState interface {
	parallel.TxnState
	ReadSet() *parallel.TxReadSet
	WriteSet() *parallel.TxWriteSet
}

// oracleDependencyDAG derives a block's dependency DAG the way the repack
// builder would, independently of the executor under test: it executes the
// transactions sequentially on a copy of statedb, recording each one's read
// and write sets through a TxnState from newTxnState (the executor's own
// factory, since a DAG is exact only for the TxnState it was recorded with)
// over a SequentialBlockState, and feeds them to
// blockexecutor.BuildDependencyDAG. The key encoding is this test's own;
// only equality between a read key and a write key matters.
func oracleDependencyDAG(config *params.ChainConfig, chain ChainContext, header *types.Header, statedb *state.StateDB, txs types.Transactions, newTxnState parallel.TxnStateFactory) (*blockexecutor.DependencyDAG, error) {
	st := statedb.Copy()
	blockState := parallel.NewSequentialBlockState(st)
	evm := vm.NewEVM(NewEVMBlockContext(header, chain, nil), vm.TxContext{}, st, config, vm.Config{})
	signer := types.MakeSigner(config, header.Number, header.Time)
	gp := new(GasPool).AddGas(header.GasLimit)
	access := make([]blockexecutor.TxAccessSets, len(txs))
	for i, tx := range txs {
		msg, err := TransactionToMessage(tx, signer, header.BaseFee)
		if err != nil {
			return nil, fmt.Errorf("oracle: tx %d: %w", i, err)
		}
		txState, ok := newTxnState(blockState, tx.Hash(), i, 0, parallel.ERROR_VERSION).(accessSetTxnState)
		if !ok {
			return nil, fmt.Errorf("oracle: tx %d: TxnState does not expose its access sets", i)
		}
		evm.Reset(NewEVMTxContext(msg), txState)
		if _, err := ApplyMessage(evm, msg, gp); err != nil {
			return nil, fmt.Errorf("oracle: apply tx %d: %w", i, err)
		}
		access[i] = accessSetsOf(txState)
		if err := txState.CommitTxn(parallel.ERROR_VERSION, 0); err != nil {
			return nil, fmt.Errorf("oracle: commit tx %d: %w", i, err)
		}
	}
	return blockexecutor.BuildDependencyDAG(access)
}

// accessSetsOf flattens a transaction's recorded reads and writes into opaque
// keys: one per touched account field, plus an "exists" key per touched
// address that a lifecycle write (create/destruct) also maps to, so a reader
// of any field depends on the last lifecycle writer of the address.
func accessSetsOf(txState accessSetTxnState) blockexecutor.TxAccessSets {
	fieldKey := func(addr common.Address, key parallel.AccountFieldKey) string {
		if key.Kind == parallel.StateObjectStorage {
			return fmt.Sprintf("%x/%d/%x", addr, key.Kind, key.Slot)
		}
		return fmt.Sprintf("%x/%d", addr, key.Kind)
	}
	existsKey := func(addr common.Address) string { return fmt.Sprintf("%x/exists", addr) }

	sets := blockexecutor.TxAccessSets{
		Reads:       map[string]struct{}{},
		Writes:      map[string]struct{}{},
		DeltaWrites: map[string]struct{}{},
	}
	txState.ReadSet().Range(func(addr common.Address, reads parallel.AccountReadSet) bool {
		sets.Reads[existsKey(addr)] = struct{}{}
		reads.Range(func(key parallel.AccountFieldKey, _ parallel.VersionedValue) bool {
			sets.Reads[fieldKey(addr, key)] = struct{}{}
			return true
		})
		return true
	})
	writeSet := txState.WriteSet()
	writeSet.Range(func(addr common.Address, writes *parallel.AccountWriteSet) {
		if _, ok := writeSet.Lifecycle(addr); ok {
			sets.Writes[existsKey(addr)] = struct{}{}
		}
		writes.Range(func(key parallel.AccountFieldKey, value *parallel.StateObjectValue) bool {
			k := fieldKey(addr, key)
			if bw, ok := value.BalanceWrite(); ok && bw.Kind == parallel.BalanceWriteDelta {
				sets.DeltaWrites[k] = struct{}{}
			} else {
				sets.Writes[k] = struct{}{}
			}
			return true
		})
	})
	return sets
}

// informedExecutorFactory wraps the informed executor factory with a DAG
// source for tests that insert blocks through the ordinary processing path:
// before each block's factory call it computes the oracle DAG for that block
// (found by its transactions among blocks) and installs it.
func informedExecutorFactory(config *params.ChainConfig, chain ChainContext, blocks []*types.Block) blockexecutor.Factory {
	return func(cfg blockexecutor.Config, b blockexecutor.Builder) (blockexecutor.Executor, error) {
		rb, ok := b.(parallel.DefaultRuntimeBuilder)
		if !ok {
			return nil, fmt.Errorf("informed test factory: unexpected builder %T", b)
		}
		var header *types.Header
		for _, block := range blocks {
			if len(block.Transactions()) == len(rb.Txs) && (len(rb.Txs) == 0 || block.Transactions()[0].Hash() == rb.Txs[0].Hash()) {
				header = block.Header()
				break
			}
		}
		if header == nil {
			return nil, fmt.Errorf("informed test factory: no block matches the runtime's %d transactions", len(rb.Txs))
		}
		dag, err := oracleDependencyDAG(config, chain, header, rb.StateDB, rb.Txs, rb.TxnStateFactory)
		if err != nil {
			return nil, err
		}
		blockexecutor.SetCurrentDependencyDAG(dag)
		return blockexecutor.NewInformedExecutorFactory(cfg, b)
	}
}

// fixedDAGExecutorFactory installs the same DAG before every block, for
// tests of the plumbing's failure path.
func fixedDAGExecutorFactory(dag *blockexecutor.DependencyDAG) blockexecutor.Factory {
	return func(cfg blockexecutor.Config, b blockexecutor.Builder) (blockexecutor.Executor, error) {
		blockexecutor.SetCurrentDependencyDAG(dag)
		return blockexecutor.NewInformedExecutorFactory(cfg, b)
	}
}

// requireInsertFailsWith inserts blocks under cfg and asserts the chain
// rejects them with an error mentioning want.
func requireInsertFailsWith(t *testing.T, gspec *Genesis, engine consensus.Engine, blocks []*types.Block, cfg vm.Config, want string) {
	t.Helper()
	chain, err := NewBlockChain(rawdb.NewMemoryDatabase(), DefaultCacheConfig, gspec, engine, cfg, common.Hash{}, false)
	if err != nil {
		t.Fatal(err)
	}
	defer chain.Stop()
	_, err = chain.InsertChain(blocks)
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("InsertChain error = %v, want one containing %q", err, want)
	}
}
