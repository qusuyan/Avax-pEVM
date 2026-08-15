// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package core

import (
	"math/big"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/consensus/dummy"
	"github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/avalanchego/vms/evm/sync/customrawdb"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/crypto"
	"github.com/ava-labs/libevm/ethdb"
	ethparams "github.com/ava-labs/libevm/params"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
)

// qmdbCacheConfig mirrors the production QMDB wiring: pruning on (archive is
// rejected), snapshots off (no trie iteration), state history bounding the
// revision window.
func qmdbCacheConfig(dataPath string) *CacheConfig {
	return &CacheConfig{
		TrieCleanLimit:            256,
		TrieDirtyLimit:            256,
		TrieDirtyCommitTarget:     20,
		TriePrefetcherParallelism: 4,
		Pruning:                   true,
		CommitInterval:            4096,
		StateHistory:              32,
		SnapshotLimit:             0,
		AcceptorQueueLimit:        64,
		StateScheme:               customrawdb.QMDBScheme,
		ChainDataDir:              dataPath,
	}
}

func createQMDBBlockChain(
	db ethdb.Database, gspec *Genesis, lastAcceptedHash common.Hash, dataPath string,
) (*BlockChain, error) {
	return NewBlockChain(
		db,
		qmdbCacheConfig(dataPath),
		gspec,
		dummy.NewFakerWithCallbacks(TestCallbacks),
		vm.Config{},
		lastAcceptedHash,
		false,
	)
}

// TestQMDBInsertChainAcceptSingleBlock drives insert -> verify -> accept and a
// restart from a copied chain data dir through the shared harness: it covers
// the skipped root check (P4), root translation on reads at parent roots,
// commit-on-accept, and the HasState(head.Root) startup gate after reopen.
func TestQMDBInsertChainAcceptSingleBlock(t *testing.T) {
	InsertChainAcceptSingleBlockTest(t, createQMDBBlockChain)
}

// TestQMDBEmptyBlocks covers the state-empty case, where a block's header
// root equals its parent's while its QMDB root is fresh.
func TestQMDBEmptyBlocks(t *testing.T) {
	EmptyBlocksTest(t, createQMDBBlockChain)
}

// TestQMDBReorgReInsert covers re-verification of a previously seen block
// (proposal re-staging and block-hash aliasing).
func TestQMDBReorgReInsert(t *testing.T) {
	ReorgReInsertTest(t, createQMDBBlockChain)
}

// TestQMDBRestartWithAcceptorTipBehind pins the regeneration path: after an
// unclean shutdown the persisted acceptor tip can lag lastAccepted, so
// reprocessState must re-execute the gap. That requires seeding the QMDB
// proposal tree's height (P7's second SetHashAndHeight site) — without it the
// first re-executed block fails Update's height check and the chain cannot
// open at all.
func TestQMDBRestartWithAcceptorTipBehind(t *testing.T) {
	require := require.New(t)

	key1, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	key2, _ := crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
	addr1 := crypto.PubkeyToAddress(key1.PublicKey)
	addr2 := crypto.PubkeyToAddress(key2.PublicKey)
	chainDB := rawdb.NewMemoryDatabase()

	gspec := &Genesis{
		Config: &params.ChainConfig{HomesteadBlock: new(big.Int)},
		Alloc:  types.GenesisAlloc{addr1: {Balance: big.NewInt(1000000)}},
	}
	dataDir := t.TempDir()
	blockchain, err := createQMDBBlockChain(chainDB, gspec, common.Hash{}, dataDir)
	require.NoError(err)

	signer := types.HomesteadSigner{}
	_, chain, _, err := GenerateChainWithGenesis(gspec, blockchain.engine, 3, 10, func(_ int, gen *BlockGen) {
		tx, _ := types.SignTx(types.NewTransaction(gen.TxNonce(addr1), addr2, big.NewInt(10000), ethparams.TxGas, nil, nil), signer, key1)
		gen.AddTx(tx)
	})
	require.NoError(err)

	_, err = blockchain.InsertChain(chain)
	require.NoError(err)

	// Accept only the first block: the committed (acceptor) tip now lags the
	// block the VM will report as last accepted after the restart.
	require.NoError(blockchain.Accept(chain[0]))
	blockchain.DrainAcceptorQueue()
	blockchain.Stop()

	// Reopening with a later last-accepted hash forces reprocessState to
	// re-execute blocks 2 and 3 against the QMDB backend.
	restarted, err := createQMDBBlockChain(chainDB, gspec, chain[2].Hash(), dataDir)
	require.NoError(err, "chain must reopen and regenerate state")
	defer restarted.Stop()

	require.Equal(chain[2].Hash(), restarted.LastAcceptedBlock().Hash())
}

// TestQMDBResumeFromSnapshotAndContinue is the measurement workflow: run from
// genesis to some height, keep the state directory + chain KV as a snapshot,
// then reopen from it and CONTINUE executing. Resuming works because the
// eth-root -> qmdb-root mapping is durably persisted as blocks are verified,
// so the reopened chain can translate the header roots of blocks it never
// executed itself.
func TestQMDBResumeFromSnapshotAndContinue(t *testing.T) {
	require := require.New(t)

	key1, _ := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	key2, _ := crypto.HexToECDSA("8a1f9a8f95be41cd7ccb6168179afb4504aefe388d1e14474d32c45c72ce7b7a")
	addr1 := crypto.PubkeyToAddress(key1.PublicKey)
	addr2 := crypto.PubkeyToAddress(key2.PublicKey)

	gspec := &Genesis{
		Config: &params.ChainConfig{HomesteadBlock: new(big.Int)},
		Alloc:  types.GenesisAlloc{addr1: {Balance: big.NewInt(1000000)}},
	}

	// Phase 1: run from genesis to block 3, accepting each block.
	chainDB := rawdb.NewMemoryDatabase()
	dataDir := t.TempDir()
	chain, err := createQMDBBlockChain(chainDB, gspec, common.Hash{}, dataDir)
	require.NoError(err)

	signer := types.HomesteadSigner{}
	_, blocks, _, err := GenerateChainWithGenesis(gspec, chain.engine, 6, 10, func(_ int, gen *BlockGen) {
		tx, _ := types.SignTx(types.NewTransaction(gen.TxNonce(addr1), addr2, big.NewInt(1000), ethparams.TxGas, nil, nil), signer, key1)
		gen.AddTx(tx)
	})
	require.NoError(err)

	for _, b := range blocks[:3] {
		require.NoError(chain.InsertBlockManual(b, true))
		require.NoError(chain.Accept(b))
	}
	chain.DrainAcceptorQueue()
	snapshotTip := blocks[2]
	chain.Stop()

	// Phase 2: take the snapshot exactly as an operator would — the QMDB
	// state directory AND the chain KV holding the root map must travel
	// together; the mapping is useless without the state and vice versa.
	snapshotDB, err := copyMemDB(chainDB)
	require.NoError(err)
	snapshotDir := copyDir(t, dataDir)

	// Phase 3: resume from the snapshot and keep executing blocks 4-6, which
	// this chain instance never saw. Block 4 opens state at block 3's header
	// root, which only resolves via the persisted mapping.
	resumed, err := createQMDBBlockChain(snapshotDB, gspec, snapshotTip.Hash(), snapshotDir)
	require.NoError(err)
	defer resumed.Stop()

	require.Equal(snapshotTip.Hash(), resumed.CurrentBlock().Hash())
	require.True(resumed.HasState(snapshotTip.Root()), "snapshot tip state must resolve after resume")

	for _, b := range blocks[3:] {
		require.NoError(resumed.InsertBlockManual(b, true), "resumed chain must execute new blocks")
		require.NoError(resumed.Accept(b))
	}
	resumed.DrainAcceptorQueue()

	// State must reflect all six blocks' transfers.
	finalState, err := resumed.StateAt(blocks[5].Root())
	require.NoError(err)
	require.Equal(uint64(6), finalState.GetNonce(addr1))
	require.Equal(uint256.NewInt(6000), finalState.GetBalance(addr2))
}
