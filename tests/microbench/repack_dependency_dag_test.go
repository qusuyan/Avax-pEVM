package microbench

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/consensus/dummy"
	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
)

// oracleDependencyDAG recomputes a block's dependency DAG independently of
// the repack builder: it executes the block's transactions sequentially on
// statedb (the parent state, with the block's upgrades applied as Process
// does), recording each one's read and write sets through a DeltaTxnState
// over a SequentialBlockState, derives opaque keys with this test's own
// encoding, and feeds them to blockexecutor.BuildDependencyDAG. Mirrors the
// oracle in coreth/core/informed_executor_e2e_test.go.
func oracleDependencyDAG(chain *core.BlockChain, block *types.Block) (*blockexecutor.DependencyDAG, error) {
	config := chain.Config()
	parent := chain.GetHeaderByHash(block.ParentHash())
	if parent == nil {
		return nil, fmt.Errorf("oracle: parent of block %d not in chain", block.NumberU64())
	}
	statedb, err := chain.StateAt(parent.Root)
	if err != nil {
		return nil, fmt.Errorf("oracle: parent state of block %d: %w", block.NumberU64(), err)
	}
	header := block.Header()
	if err := core.ApplyUpgrades(config, &parent.Time, core.NewBlockContext(header.Number, header.Time), statedb); err != nil {
		return nil, fmt.Errorf("oracle: apply upgrades for block %d: %w", block.NumberU64(), err)
	}
	blockState := parallel.NewSequentialBlockState(statedb)
	evm := vm.NewEVM(core.NewEVMBlockContext(header, chain, nil), vm.TxContext{}, statedb, config, vm.Config{})
	signer := types.MakeSigner(config, header.Number, header.Time)
	gp := new(core.GasPool).AddGas(header.GasLimit)
	txs := block.Transactions()
	access := make([]blockexecutor.TxAccessSets, len(txs))
	for i, tx := range txs {
		msg, err := core.TransactionToMessage(tx, signer, header.BaseFee)
		if err != nil {
			return nil, fmt.Errorf("oracle: tx %d: %w", i, err)
		}
		txState := parallel.NewDeltaTxnState(blockState, tx.Hash(), i, 0, parallel.ERROR_VERSION)
		evm.Reset(core.NewEVMTxContext(msg), txState)
		if _, err := core.ApplyMessage(evm, msg, gp); err != nil {
			return nil, fmt.Errorf("oracle: apply tx %d: %w", i, err)
		}
		access[i] = oracleAccessSets(txState)
		if err := txState.CommitTxn(parallel.ERROR_VERSION, 0); err != nil {
			return nil, fmt.Errorf("oracle: commit tx %d: %w", i, err)
		}
	}
	return blockexecutor.BuildDependencyDAG(access)
}

// oracleAccessSets flattens a transaction's recorded reads and writes into
// opaque keys: one per touched account field, plus an "exists" key per
// touched address that a lifecycle write also maps to.
func oracleAccessSets(txState *parallel.DeltaTxnState) blockexecutor.TxAccessSets {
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

func requireSameDAG(t *testing.T, policy string, height uint64, want, got *blockexecutor.DependencyDAG) {
	t.Helper()
	if want.TxCount() != got.TxCount() {
		t.Fatalf("%s block %d: emitted DAG has %d txs, oracle %d", policy, height, got.TxCount(), want.TxCount())
	}
	for b := range want.Preds {
		w, g := want.Preds[b], got.Preds[b]
		if len(w) != len(g) {
			t.Fatalf("%s block %d tx %d: emitted preds %v, oracle %v", policy, height, b, g, w)
		}
		for i := range w {
			if w[i] != g[i] {
				t.Fatalf("%s block %d tx %d: emitted preds %v, oracle %v", policy, height, b, g, w)
			}
		}
	}
}

// TestRepackEmittedDependencyDAGsMatchOracle packs a conflict-heavy stream
// through every repack policy with DAG emission on and checks, per emitted
// block: a DAG is present and describes the block; its longest path relates
// to the policy's LongestChain as documented (equal for the cross-worker
// policies, which follow both write sets; never shorter for sequential_fill
// and very_bad, whose chains ignore delta writers); and it equals the DAG an
// independent sequential re-execution derives. Finally the blocks are
// replayed under the informed executor with the emitted DAGs, and every
// transaction must succeed with the roots the serial headers carry.
func TestRepackEmittedDependencyDAGsMatchOracle(t *testing.T) {
	for _, policy := range []string{
		packingPolicySequentialFill,
		packingPolicyCrossWorker,
		packingPolicyCrossWorkerFoldWAW,
		packingPolicyLazyOpen,
		packingPolicyVeryBad,
	} {
		t.Run(policy, func(t *testing.T) {
			cfg := repackE2EConfig{
				PackingPolicy: policy,
				NumContracts:  2,
				ZipfS:         1.0,
				NumKeys:       4,
				KeysPerTx:     2,
				HashRounds:    1,
				TargetBlocks:  4,
				TTL:           2,
				Operation:     ReadWrite,
				NumWorkers:    2,
				TxnStateType:  parallel.TxnStateTypeDelta,
				GasLimit:      2_000_000,
			}
			setup, _ := newRepackE2ESetup(t, cfg, rand.New(rand.NewPCG(11, 12)))
			if len(setup.DependencyDAGs) != len(setup.BenchmarkBlocks) || len(setup.LongestChains) != len(setup.BenchmarkBlocks) {
				t.Fatalf("%d DAGs and %d chains for %d blocks", len(setup.DependencyDAGs), len(setup.LongestChains), len(setup.BenchmarkBlocks))
			}
			if countRepackE2ETransactions(setup.BenchmarkBlocks) == 0 {
				t.Fatal("no transactions packed")
			}
			crossWorker := policy != packingPolicySequentialFill && policy != packingPolicyVeryBad

			// Serial chain: the oracle's parent states, and the reference the
			// informed replay is checked against by InsertChain.
			serial, err := core.NewBlockChain(rawdb.NewMemoryDatabase(), core.DefaultCacheConfig, setup.Gspec, dummy.NewCoinbaseFaker(), vm.Config{}, common.Hash{}, false)
			if err != nil {
				t.Fatal(err)
			}
			defer serial.Stop()
			if _, err := serial.InsertChain(setup.DeployBlocks); err != nil {
				t.Fatalf("insert deploy blocks: %v", err)
			}
			totalEdges, totalTxs := 0, 0
			for i, block := range setup.BenchmarkBlocks {
				totalEdges += setup.DependencyDAGs[i].EdgeCount()
				totalTxs += block.Transactions().Len()
				dag := setup.DependencyDAGs[i]
				if err := dag.ValidateForBlock(block.Transactions().Len()); err != nil {
					t.Fatalf("%s block %d: %v", policy, block.NumberU64(), err)
				}
				path, chain := dag.LongestPath(), setup.LongestChains[i]
				if crossWorker && path != chain {
					t.Fatalf("%s block %d: DAG longest path %d != policy LongestChain %d", policy, block.NumberU64(), path, chain)
				}
				if path < chain {
					t.Fatalf("%s block %d: DAG longest path %d < policy LongestChain %d", policy, block.NumberU64(), path, chain)
				}
				want, err := oracleDependencyDAG(serial, block)
				if err != nil {
					t.Fatal(err)
				}
				requireSameDAG(t, policy, block.NumberU64(), want, dag)
				if _, err := serial.InsertChain([]*types.Block{block}); err != nil {
					t.Fatalf("serial insert of block %d: %v", block.NumberU64(), err)
				}
			}
			// The workload is conflict-heavy (Zipf over two contracts, four
			// keys): a DAG without edges would mean the test checks nothing.
			if totalEdges == 0 {
				t.Fatalf("%s: no dependency edges over %d txs", policy, totalTxs)
			}
			t.Logf("%s: %d txs, %d edges", policy, totalTxs, totalEdges)

			// Replay under the informed executor with the emitted DAGs.
			vmCfg := buildRepackVMConfig(repackE2EConfig{ExecutorType: blockexecutor.ExecutorTypeInformed, NumWorkers: 4, TxnStateType: parallel.TxnStateTypeDelta})
			prev := blockexecutor.SetCurrentDependencyDAG(nil)
			defer blockexecutor.SetCurrentDependencyDAG(prev)
			informed, err := core.NewBlockChain(rawdb.NewMemoryDatabase(), core.DefaultCacheConfig, setup.Gspec, dummy.NewCoinbaseFaker(), vmCfg, common.Hash{}, false)
			if err != nil {
				t.Fatal(err)
			}
			defer informed.Stop()
			if err := insertRepackBlocks(informed, setup.DeployBlocks, nil, nil, false, true); err != nil {
				t.Fatalf("informed deploy insert: %v", err)
			}
			if err := insertRepackBlocks(informed, setup.BenchmarkBlocks, nil, setup.DependencyDAGs, false, true); err != nil {
				t.Fatalf("informed benchmark insert: %v", err)
			}
			if err := checkRepackReceiptsSuccessful(informed, setup.BenchmarkBlocks); err != nil {
				t.Fatal(err)
			}
		})
	}
}
