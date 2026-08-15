// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package qmdb

import (
	"testing"
	"time"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/crypto"
	"github.com/ava-labs/libevm/ethdb"
	"github.com/ava-labs/libevm/libevm/stateconf"
	"github.com/stretchr/testify/require"
)

func testConfig(dir string) TrieDBConfig {
	cfg := DefaultConfig(dir)
	cfg.RevisionsInMemory = 8
	cfg.PruneInterval = 0 // deterministic tests: no background pruning
	return cfg
}

// markGenesisWritten records a canonical genesis in the chain KV. Production
// always has one by the time a restart happens; without it the adapter's
// first-boot crash recovery (correctly) treats the state as orphaned and
// truncates.
func markGenesisWritten(kv ethdb.Database) {
	rawdb.WriteCanonicalHash(kv, blockHash(0xFF), 0)
}

// newTestDB opens a QMDB TrieDB over a fresh temp dir and in-memory chain KV.
func newTestDB(t *testing.T) (*TrieDB, ethdb.Database) {
	t.Helper()
	kv := rawdb.NewMemoryDatabase()
	markGenesisWritten(kv)
	db, err := New(testConfig(t.TempDir()), kv)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db, kv
}

func addr(n byte) common.Address {
	var a common.Address
	a[0] = n
	return a
}

func account(nonce uint64) *types.StateAccount {
	return &types.StateAccount{
		Nonce:    nonce,
		Balance:  common.U2560,
		Root:     types.EmptyRootHash,
		CodeHash: types.EmptyCodeHash.Bytes(),
	}
}

func blockHash(n byte) common.Hash {
	var h common.Hash
	h[31] = n
	return h
}

func payload(parent, block common.Hash) stateconf.TrieDBUpdateOption {
	return stateconf.WithTrieDBUpdatePayload(parent, block)
}

// commitBlock runs the full verify+accept choreography for one block:
// open trie at parentEth, apply writes, Hash (stages proposals), Update
// (binds a block), RegisterRoot (binds the eth root + persists), Commit.
func commitBlock(
	t *testing.T, db *TrieDB,
	parentEth, ethRoot, parentBlock, block common.Hash, height uint64,
	write func(tr *accountTrie),
) common.Hash {
	t.Helper()
	tr, err := newAccountTrie(parentEth, db)
	require.NoError(t, err)
	write(tr)

	qmdbRoot := tr.Hash()
	require.NotEqual(t, common.Hash{}, qmdbRoot)

	require.NoError(t, db.Update(qmdbRoot, parentEth, height, nil, nil, payload(parentBlock, block)))
	require.NoError(t, db.RegisterRoot(ethRoot, block, qmdbRoot))
	require.NoError(t, db.Commit(ethRoot, false))
	return qmdbRoot
}

// TestFreshDBIdentities pins the fresh-database contract: the tree carries
// the MPT empty root as its eth identity so genesis-time OpenTrie resolves.
func TestFreshDBIdentities(t *testing.T) {
	db, _ := newTestDB(t)

	require.False(t, db.Initialized(common.Hash{}))
	require.Equal(t, types.EmptyRootHash, db.tree.ethRoot)

	// Genesis-style read at the MPT empty root works (fresh-DB alias).
	tr, err := newAccountTrie(types.EmptyRootHash, db)
	require.NoError(t, err)
	acct, err := tr.GetAccount(addr(1))
	require.NoError(t, err)
	require.Nil(t, acct)
}

// TestCommitEmptyProposal is the port of firewood's TestCommitEmptyGenesis.
// QMDB roots are unique per commit, so the assertion is self-consistency
// (Hash() == the committed root), not equality with EmptyRootHash.
func TestCommitEmptyProposal(t *testing.T) {
	db, _ := newTestDB(t)

	tr, err := newAccountTrie(types.EmptyRootHash, db)
	require.NoError(t, err)

	// No writes at all: an empty proposal still hashes and commits.
	root := tr.Hash()
	require.NotEqual(t, common.Hash{}, root)
	require.NotEqual(t, types.EmptyRootHash, root, "qmdb roots are never the MPT empty root")

	ethRoot := blockHash(0xE0)
	require.NoError(t, db.Update(root, types.EmptyRootHash, 0, nil, nil, payload(common.Hash{}, blockHash(1))))
	require.NoError(t, db.RegisterRoot(ethRoot, blockHash(1), root))
	require.NoError(t, db.Commit(ethRoot, false))

	require.True(t, db.Initialized(common.Hash{}))
	require.Equal(t, root, db.tree.root)
	require.Equal(t, ethRoot, db.tree.ethRoot)
}

// TestAccountPersistence ports firewood's test: state is readable through a
// live proposal's root before commit, and through the eth root after.
func TestAccountPersistence(t *testing.T) {
	db, _ := newTestDB(t)

	tr, err := newAccountTrie(types.EmptyRootHash, db)
	require.NoError(t, err)
	require.NoError(t, tr.UpdateAccount(addr(1), account(7)))

	qmdbRoot := tr.Hash()
	ethRoot := blockHash(0xE1)
	require.NoError(t, db.Update(qmdbRoot, types.EmptyRootHash, 0, nil, nil, payload(common.Hash{}, blockHash(1))))
	require.NoError(t, db.RegisterRoot(ethRoot, blockHash(1), qmdbRoot))

	// Readable before commit, via the registered eth root.
	pre, err := newAccountTrie(ethRoot, db)
	require.NoError(t, err)
	acct, err := pre.GetAccount(addr(1))
	require.NoError(t, err)
	require.NotNil(t, acct)
	require.Equal(t, uint64(7), acct.Nonce)

	require.NoError(t, db.Commit(ethRoot, false))

	// ...and after.
	post, err := newAccountTrie(ethRoot, db)
	require.NoError(t, err)
	acct, err = post.GetAccount(addr(1))
	require.NoError(t, err)
	require.NotNil(t, acct)
	require.Equal(t, uint64(7), acct.Nonce)
}

// TestUpdateWithWrongParameters ports firewood's test: a mismatched height
// is rejected and leaves the staging intact so a corrected retry succeeds.
func TestUpdateWithWrongParameters(t *testing.T) {
	db, _ := newTestDB(t)

	tr, err := newAccountTrie(types.EmptyRootHash, db)
	require.NoError(t, err)
	require.NoError(t, tr.UpdateAccount(addr(1), account(1)))
	root := tr.Hash()

	// Wrong height -> error, staging retained.
	err = db.Update(root, types.EmptyRootHash, 42, nil, nil, payload(common.Hash{}, blockHash(1)))
	require.ErrorIs(t, err, errUnexpectedProposalFound)

	// Corrected retry succeeds.
	require.NoError(t, db.Update(root, types.EmptyRootHash, 0, nil, nil, payload(common.Hash{}, blockHash(1))))
}

// TestUpdateClearsStaging ports firewood's TestParallelHashing pin: a
// successful Update clears ALL staged candidates.
func TestUpdateClearsStaging(t *testing.T) {
	db, _ := newTestDB(t)

	tr, err := newAccountTrie(types.EmptyRootHash, db)
	require.NoError(t, err)
	require.NoError(t, tr.UpdateAccount(addr(1), account(1)))
	root := tr.Hash()

	require.NoError(t, db.Update(root, types.EmptyRootHash, 0, nil, nil, payload(common.Hash{}, blockHash(1))))
	require.Empty(t, db.possible)

	// A second Update without re-staging finds nothing.
	err = db.Update(root, types.EmptyRootHash, 0, nil, nil, payload(common.Hash{}, blockHash(2)))
	require.ErrorIs(t, err, errNoProposalFound)
}

// TestRootTranslationAcrossRestart pins the durable eth→qmdb root map: after
// reopening, the committed tip's eth root still resolves and reads work.
func TestRootTranslationAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	kv := rawdb.NewMemoryDatabase()
	markGenesisWritten(kv)

	db, err := New(testConfig(dir), kv)
	require.NoError(t, err)

	ethRoot := blockHash(0xE2)
	commitBlock(t, db, types.EmptyRootHash, ethRoot, common.Hash{}, blockHash(1), 0, func(tr *accountTrie) {
		require.NoError(t, tr.UpdateAccount(addr(9), account(3)))
	})
	require.NoError(t, db.Close())

	// Reopen: reconciliation must recover the tip's eth identity.
	db2, err := New(testConfig(dir), kv)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db2.Close() })

	require.Equal(t, ethRoot, db2.tree.ethRoot)
	tr, err := newAccountTrie(ethRoot, db2)
	require.NoError(t, err)
	acct, err := tr.GetAccount(addr(9))
	require.NoError(t, err)
	require.NotNil(t, acct)
	require.Equal(t, uint64(3), acct.Nonce)
}

// TestReconciliationDropsDanglingEntries pins that entries whose qmdb
// revision no longer resolves are removed at startup.
func TestReconciliationDropsDanglingEntries(t *testing.T) {
	dir := t.TempDir()
	kv := rawdb.NewMemoryDatabase()
	markGenesisWritten(kv)

	db, err := New(testConfig(dir), kv)
	require.NoError(t, err)
	ethRoot := blockHash(0xE3)
	commitBlock(t, db, types.EmptyRootHash, ethRoot, common.Hash{}, blockHash(1), 0, func(tr *accountTrie) {
		require.NoError(t, tr.UpdateAccount(addr(1), account(1)))
	})
	require.NoError(t, db.Close())

	// Inject a dangling entry pointing at a root qmdb never committed.
	bogusEth, bogusBlock := blockHash(0xBE), blockHash(0xBB)
	require.NoError(t, kv.Put(rootMapKey(bogusEth, bogusBlock), blockHash(0xCC).Bytes()))

	db2, err := New(testConfig(dir), kv)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db2.Close() })

	has, err := kv.Has(rootMapKey(bogusEth, bogusBlock))
	require.NoError(t, err)
	require.False(t, has, "dangling entry must be dropped at startup")
}

// TestFirstBootCrashTruncates pins the first-boot recovery: qmdb state
// without a durable rawdb genesis is truncated so genesis re-runs cleanly.
func TestFirstBootCrashTruncates(t *testing.T) {
	dir := t.TempDir()
	kv := rawdb.NewMemoryDatabase()

	db, err := New(testConfig(dir), kv)
	require.NoError(t, err)
	commitBlock(t, db, types.EmptyRootHash, blockHash(0xE4), common.Hash{}, blockHash(1), 0, func(tr *accountTrie) {
		require.NoError(t, tr.UpdateAccount(addr(1), account(1)))
	})
	require.True(t, db.Initialized(common.Hash{}))
	require.NoError(t, db.Close())

	// The chain KV has no canonical genesis: simulate the crash window.
	db2, err := New(testConfig(dir), kv)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db2.Close() })

	require.False(t, db2.Initialized(common.Hash{}), "qmdb must be truncated back to fresh")
	require.Equal(t, types.EmptyRootHash, db2.tree.ethRoot)
	it := kv.NewIterator(rootMapPrefix, nil)
	defer it.Release()
	require.False(t, it.Next(), "root map must be cleared with the truncate")
}

// TestArchiveRejected pins that archive mode fails at construction.
func TestArchiveRejected(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.Archive = true
	_, err := New(cfg, rawdb.NewMemoryDatabase())
	require.ErrorIs(t, err, errArchiveUnsupported)
}

// TestGenerationKeyedDeletion pins the DeleteAccount deviation: storage of a
// deleted account is unreachable, and a same-instance recreation keys under
// the new generation (CREATE2 resurrection cannot see old slots).
func TestGenerationKeyedDeletion(t *testing.T) {
	db, _ := newTestDB(t)

	// Block 0: account with one storage slot.
	slot := []byte("slot")
	ethRoot0 := blockHash(0xA0)
	commitBlock(t, db, types.EmptyRootHash, ethRoot0, common.Hash{}, blockHash(1), 0, func(tr *accountTrie) {
		require.NoError(t, tr.UpdateAccount(addr(5), account(1)))
		require.NoError(t, tr.UpdateStorage(addr(5), slot, []byte("v1")))
	})

	tr, err := newAccountTrie(ethRoot0, db)
	require.NoError(t, err)
	got, err := tr.GetStorage(addr(5), slot)
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), got)

	// Block 1: delete the account, then recreate it in the SAME trie
	// instance without re-writing storage.
	ethRoot1 := blockHash(0xA1)
	commitBlock(t, db, ethRoot0, ethRoot1, blockHash(1), blockHash(2), 1, func(tr *accountTrie) {
		require.NoError(t, tr.DeleteAccount(addr(5)))
		require.NoError(t, tr.UpdateAccount(addr(5), account(2)))
	})

	after, err := newAccountTrie(ethRoot1, db)
	require.NoError(t, err)
	acct, err := after.GetAccount(addr(5))
	require.NoError(t, err)
	require.NotNil(t, acct, "account was recreated")
	require.Equal(t, uint64(2), acct.Nonce)

	// The pre-deletion slot must be invisible to the resurrected account.
	got, err = after.GetStorage(addr(5), slot)
	require.NoError(t, err)
	require.Nil(t, got, "old-generation storage must be unreachable after DeleteAccount")

	// A read at the OLD root still sees the old value (generation is read
	// through the trie's own revision, never the latest state).
	old, err := newAccountTrie(ethRoot0, db)
	require.NoError(t, err)
	got, err = old.GetStorage(addr(5), slot)
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), got)
}

// TestGenerationVisibleWithinInstance pins that a staged generation bump is
// visible to subsequent storage writes on the same trie instance, and that
// the new slot is readable after commit while the old one is not.
func TestGenerationVisibleWithinInstance(t *testing.T) {
	db, _ := newTestDB(t)

	slot := []byte("s")
	ethRoot0 := blockHash(0xB0)
	commitBlock(t, db, types.EmptyRootHash, ethRoot0, common.Hash{}, blockHash(1), 0, func(tr *accountTrie) {
		require.NoError(t, tr.UpdateAccount(addr(6), account(1)))
		require.NoError(t, tr.UpdateStorage(addr(6), slot, []byte("old")))
	})

	ethRoot1 := blockHash(0xB1)
	commitBlock(t, db, ethRoot0, ethRoot1, blockHash(1), blockHash(2), 1, func(tr *accountTrie) {
		require.NoError(t, tr.DeleteAccount(addr(6)))
		require.NoError(t, tr.UpdateAccount(addr(6), account(2)))
		// Written AFTER the bump: must land under the new generation.
		require.NoError(t, tr.UpdateStorage(addr(6), slot, []byte("new")))
	})

	after, err := newAccountTrie(ethRoot1, db)
	require.NoError(t, err)
	got, err := after.GetStorage(addr(6), slot)
	require.NoError(t, err)
	require.Equal(t, []byte("new"), got)
}

// TestCopyPreservesGenerations pins that Copy deep-copies the generation
// cache (the prefetcher copies tries mid-block).
func TestCopyPreservesGenerations(t *testing.T) {
	db, _ := newTestDB(t)

	tr, err := newAccountTrie(types.EmptyRootHash, db)
	require.NoError(t, err)
	require.NoError(t, tr.UpdateAccount(addr(7), account(1)))
	require.NoError(t, tr.DeleteAccount(addr(7)))

	cp := tr.Copy()
	accountHash := crypto.Keccak256Hash(addr(7).Bytes())
	require.Equal(t, uint64(1), cp.gens[accountHash], "staged generation must survive Copy")

	// Mutating the copy must not affect the original.
	cp.gens[accountHash] = 99
	require.Equal(t, uint64(1), tr.gens[accountHash])
}

// TestStateEmptyBlockAliasing pins the many-to-one eth-root case: a block
// whose eth root equals its parent's still gets a distinct qmdb root, and
// both Update binding and Commit resolution stay correct.
func TestStateEmptyBlockAliasing(t *testing.T) {
	db, _ := newTestDB(t)

	ethRoot0 := blockHash(0xC0)
	root0 := commitBlock(t, db, types.EmptyRootHash, ethRoot0, common.Hash{}, blockHash(1), 0, func(tr *accountTrie) {
		require.NoError(t, tr.UpdateAccount(addr(1), account(1)))
	})

	// Block 2 writes nothing: under a real chain its header root would equal
	// block 1's (state-empty). The qmdb root must differ.
	root1 := commitBlock(t, db, ethRoot0, ethRoot0, blockHash(1), blockHash(2), 1, func(*accountTrie) {})
	require.NotEqual(t, root0, root1, "qmdb roots are unique per commit")
	require.Equal(t, root1, db.tree.root)
	require.Equal(t, ethRoot0, db.tree.ethRoot)

	// Reads at the shared eth root resolve to the newest binding.
	tr, err := newAccountTrie(ethRoot0, db)
	require.NoError(t, err)
	acct, err := tr.GetAccount(addr(1))
	require.NoError(t, err)
	require.NotNil(t, acct)
}

// TestIdenticalSiblingsDedupe pins the propose-determinism contract Commit
// relies on: two identical stagings on one parent produce the same qmdb root
// and collapse into a single tracked proposal.
func TestIdenticalSiblingsDedupe(t *testing.T) {
	db, _ := newTestDB(t)

	mk := func() common.Hash {
		tr, err := newAccountTrie(types.EmptyRootHash, db)
		require.NoError(t, err)
		require.NoError(t, tr.UpdateAccount(addr(3), account(5)))
		return tr.Hash()
	}

	rootA := mk()
	require.NoError(t, db.Update(rootA, types.EmptyRootHash, 0, nil, nil, payload(common.Hash{}, blockHash(1))))

	rootB := mk()
	require.Equal(t, rootA, rootB, "identical ops on one parent must produce one root")

	// The second block hash aliases the same proposal rather than adding one.
	require.NoError(t, db.Update(rootB, types.EmptyRootHash, 0, nil, nil, payload(common.Hash{}, blockHash(2))))
	require.Len(t, db.byStateRoot[rootA], 1)
}

// TestCommitResolvesBothRootSpaces pins that Commit accepts a native qmdb
// root (the reprocessState path) as well as an eth root (AcceptTrie).
func TestCommitResolvesBothRootSpaces(t *testing.T) {
	db, _ := newTestDB(t)

	tr, err := newAccountTrie(types.EmptyRootHash, db)
	require.NoError(t, err)
	require.NoError(t, tr.UpdateAccount(addr(2), account(1)))
	qmdbRoot := tr.Hash()

	require.NoError(t, db.Update(qmdbRoot, types.EmptyRootHash, 0, nil, nil, payload(common.Hash{}, blockHash(1))))
	require.NoError(t, db.RegisterRoot(blockHash(0xD0), blockHash(1), qmdbRoot))

	// Commit by NATIVE qmdb root.
	require.NoError(t, db.Commit(qmdbRoot, false))
	require.Equal(t, qmdbRoot, db.tree.root)
}

// TestCloseIsIdempotent pins Close's repeated-call safety.
func TestCloseIsIdempotent(t *testing.T) {
	db, _ := newTestDB(t)
	require.NoError(t, db.Close())
	require.NoError(t, db.Close())
}

// TestCommitFailureLeavesTreeDroppable pins that a proposal whose commit
// failed is unlinked from the tree and every index, so a later Close or
// sibling Commit cannot fault on its consumed handle.
func TestCommitFailureLeavesTreeDroppable(t *testing.T) {
	db, _ := newTestDB(t)

	tr, err := newAccountTrie(types.EmptyRootHash, db)
	require.NoError(t, err)
	require.NoError(t, tr.UpdateAccount(addr(1), account(1)))
	root := tr.Hash()
	require.NoError(t, db.Update(root, types.EmptyRootHash, 0, nil, nil, payload(common.Hash{}, blockHash(1))))
	require.NoError(t, db.RegisterRoot(blockHash(0xF0), blockHash(1), root))

	// Simulate the post-commit failure path: the FFI consumed the handle and
	// the adapter must discard the proposal.
	db.Lock()
	p := db.byBlockHash[blockHash(1)]
	require.NotNil(t, p)
	require.NoError(t, p.handle.Commit())
	p.handle = nil
	db.discardDeadProposal(p)
	db.Unlock()

	require.Empty(t, db.byStateRoot[root], "dead proposal must leave the qmdb index")
	require.Empty(t, db.byEthRoot[blockHash(0xF0)], "dead proposal must leave the eth index")
	require.NotContains(t, db.byBlockHash, blockHash(1))

	// Close must not panic on the consumed handle.
	require.NoError(t, db.Close())
}

// TestRestagingSupersedes pins that staging the same block twice before its
// Update leaves ONE candidate per (parent, root) — otherwise the sole-
// candidate fallback that the state-empty aliasing case depends on breaks.
func TestRestagingSupersedes(t *testing.T) {
	db, _ := newTestDB(t)

	stage := func() common.Hash {
		tr, err := newAccountTrie(types.EmptyRootHash, db)
		require.NoError(t, err)
		require.NoError(t, tr.UpdateAccount(addr(4), account(2)))
		return tr.Hash()
	}
	root := stage()
	require.Len(t, db.possible[common.Hash{}], 1)

	// Re-stage (coreth does this: miner finalize, then the consuming verify).
	require.Equal(t, root, stage())
	require.Len(t, db.possible[common.Hash{}], 1, "re-staging must supersede, not accumulate")

	require.NoError(t, db.Update(root, types.EmptyRootHash, 0, nil, nil, payload(common.Hash{}, blockHash(1))))
}

// TestStateEmptyAliasingWithUncommittedParent exercises the many-to-one
// eth-root case for real: a verified-but-uncommitted block and its
// state-empty child share an eth root with distinct qmdb roots, so staging a
// grandchild produces multiple candidates that must bind by parent block
// hash despite a non-matching advisory root.
func TestStateEmptyAliasingWithUncommittedParent(t *testing.T) {
	db, _ := newTestDB(t)

	sharedEth := blockHash(0xC7)

	// Block 1: verified + registered, NOT committed.
	tr1, err := newAccountTrie(types.EmptyRootHash, db)
	require.NoError(t, err)
	require.NoError(t, tr1.UpdateAccount(addr(1), account(1)))
	root1 := tr1.Hash()
	require.NoError(t, db.Update(root1, types.EmptyRootHash, 0, nil, nil, payload(common.Hash{}, blockHash(1))))
	require.NoError(t, db.RegisterRoot(sharedEth, blockHash(1), root1))

	// Block 2: state-empty child of block 1 => SAME eth root, new qmdb root.
	tr2, err := newAccountTrie(sharedEth, db)
	require.NoError(t, err)
	root2 := tr2.Hash()
	require.NotEqual(t, root1, root2)
	require.NoError(t, db.Update(root2, sharedEth, 1, nil, nil, payload(blockHash(1), blockHash(2))))
	require.NoError(t, db.RegisterRoot(sharedEth, blockHash(2), root2))

	// Block 3: staging against the shared eth root fans out to BOTH parents.
	tr3, err := newAccountTrie(sharedEth, db)
	require.NoError(t, err)
	require.NoError(t, tr3.UpdateAccount(addr(2), account(9)))
	advisory := tr3.Hash()
	require.Len(t, db.possible[blockHash(1)], 1)
	require.Len(t, db.possible[blockHash(2)], 1)

	// Binding by parent block hash succeeds even when the advisory root
	// belongs to the other candidate.
	require.NoError(t, db.Update(advisory, sharedEth, 2, nil, nil, payload(blockHash(2), blockHash(3))))
	bound := db.byBlockHash[blockHash(3)]
	require.NotNil(t, bound)
	require.Equal(t, root2, bound.parent.root, "must bind to the block-2 candidate")

	// Commit walks the chain in order; each resolves via the parent==tree filter.
	require.NoError(t, db.Commit(sharedEth, false))
	require.Equal(t, root1, db.tree.root)
	require.NoError(t, db.Commit(sharedEth, false))
	require.Equal(t, root2, db.tree.root)
}

// TestUpdateAmbiguousStagingIsLoud pins that an unresolvable multi-candidate
// selection errors instead of silently binding the wrong proposal.
func TestUpdateAmbiguousStagingIsLoud(t *testing.T) {
	db, _ := newTestDB(t)

	// Two distinct candidates staged under one parent block hash.
	p1 := &proposal{proposalMeta: &proposalMeta{root: blockHash(0x11), blockHashes: map[common.Hash]struct{}{}}}
	p2 := &proposal{proposalMeta: &proposalMeta{root: blockHash(0x22), blockHashes: map[common.Hash]struct{}{}}}
	db.Lock()
	db.possible[blockHash(1)] = []*proposal{p1, p2}
	db.Unlock()

	err := db.Update(blockHash(0x33), types.EmptyRootHash, 1, nil, nil, payload(blockHash(1), blockHash(2)))
	require.ErrorIs(t, err, errNoProposalFound)
	require.Contains(t, err.Error(), errAmbiguousProposal.Error())
}

// TestRegisterRootPersistsBeforeCommit pins the map-entry-before-commit
// invariant: the durable mapping exists as soon as the block is verified.
func TestRegisterRootPersistsBeforeCommit(t *testing.T) {
	db, kv := newTestDB(t)

	tr, err := newAccountTrie(types.EmptyRootHash, db)
	require.NoError(t, err)
	require.NoError(t, tr.UpdateAccount(addr(1), account(1)))
	root := tr.Hash()
	ethRoot := blockHash(0xF1)

	require.NoError(t, db.Update(root, types.EmptyRootHash, 0, nil, nil, payload(common.Hash{}, blockHash(1))))
	require.NoError(t, db.RegisterRoot(ethRoot, blockHash(1), root))

	has, err := kv.Has(rootMapKey(ethRoot, blockHash(1)))
	require.NoError(t, err)
	require.True(t, has, "mapping must be durable before any commit")

	require.NoError(t, db.Commit(ethRoot, false))
}

// TestReconciliationFailsWhenTipUnmapped pins the loud half of startup
// reconciliation: a committed tip with no surviving mapping is fatal.
func TestReconciliationFailsWhenTipUnmapped(t *testing.T) {
	dir := t.TempDir()
	kv := rawdb.NewMemoryDatabase()
	markGenesisWritten(kv)

	db, err := New(testConfig(dir), kv)
	require.NoError(t, err)
	ethRoot := blockHash(0xF2)
	commitBlock(t, db, types.EmptyRootHash, ethRoot, common.Hash{}, blockHash(1), 0, func(tr *accountTrie) {
		require.NoError(t, tr.UpdateAccount(addr(1), account(1)))
	})
	require.NoError(t, db.Close())

	// Simulate a lost mapping (crash between commit and the KV write).
	require.NoError(t, kv.Delete(rootMapKey(ethRoot, blockHash(1))))

	_, err = New(testConfig(dir), kv)
	require.ErrorIs(t, err, errUnreconciledState)
}

// TestPruneScheduledEveryInterval pins the prune scheduler.
func TestPruneScheduledEveryInterval(t *testing.T) {
	kv := rawdb.NewMemoryDatabase()
	markGenesisWritten(kv)
	cfg := testConfig(t.TempDir())
	cfg.PruneInterval = 2
	db, err := New(cfg, kv)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	before := pruneCount.Snapshot().Count()
	parentEth, parentBlock := types.EmptyRootHash, common.Hash{}
	for i := 0; i < 4; i++ {
		ethRoot, block := blockHash(byte(0x70+i)), blockHash(byte(0x80+i))
		nonce := uint64(i + 1)
		commitBlock(t, db, parentEth, ethRoot, parentBlock, block, uint64(i), func(tr *accountTrie) {
			require.NoError(t, tr.UpdateAccount(addr(1), account(nonce)))
		})
		parentEth, parentBlock = ethRoot, block
	}

	require.Eventually(t, func() bool {
		return pruneCount.Snapshot().Count() > before
	}, 10*time.Second, 20*time.Millisecond, "scheduled prune must run")
}

// TestReaderSkipsUnresolvableMapping pins that an unresolvable KV mapping
// does not shadow a good one. The bogus entry sorts BEFORE the real one and
// the in-memory binding is cleared, so the KV candidate legs are the ones
// actually exercised.
func TestReaderSkipsUnresolvableMapping(t *testing.T) {
	db, kv := newTestDB(t)

	ethRoot := blockHash(0xF3)
	commitBlock(t, db, types.EmptyRootHash, ethRoot, common.Hash{}, blockHash(0x40), 0, func(tr *accountTrie) {
		require.NoError(t, tr.UpdateAccount(addr(8), account(4)))
	})

	// Drop the in-memory binding so resolution must go through the KV map.
	db.Lock()
	db.tree.ethRoot = common.Hash{}
	db.Unlock()

	// Bogus entry under the SAME eth root, with a block hash that sorts
	// before the real one (0x10 < 0x40).
	bogusKey := rootMapKey(ethRoot, blockHash(0x10))
	require.NoError(t, kv.Put(bogusKey, blockHash(0xEE).Bytes()))

	tr, err := newAccountTrie(ethRoot, db)
	require.NoError(t, err)
	acct, err := tr.GetAccount(addr(8))
	require.NoError(t, err)
	require.NotNil(t, acct, "an unresolvable mapping must not shadow the live one")
	require.Equal(t, uint64(4), acct.Nonce)

	// The stale entry is intentionally left in place (see Reader): it is
	// bounded by commit-time pruning and cleaned at the next startup.
	has, err := kv.Has(bogusKey)
	require.NoError(t, err)
	require.True(t, has)
}

// TestReaderKeepsMappingsOnTransientError pins that a non-permanent revision
// error (e.g. a closed database during shutdown) never deletes mappings —
// deleting the tip's entry would make the next startup fatal.
func TestReaderKeepsMappingsOnTransientError(t *testing.T) {
	dir := t.TempDir()
	kv := rawdb.NewMemoryDatabase()
	markGenesisWritten(kv)
	db, err := New(testConfig(dir), kv)
	require.NoError(t, err)

	ethRoot := blockHash(0xF6)
	commitBlock(t, db, types.EmptyRootHash, ethRoot, common.Hash{}, blockHash(1), 0, func(tr *accountTrie) {
		require.NoError(t, tr.UpdateAccount(addr(1), account(1)))
	})
	key := rootMapKey(ethRoot, blockHash(1))

	// Close the database, then read: every candidate now fails with a
	// transient (closed) error.
	require.NoError(t, db.Close())
	_, err = db.Reader(ethRoot)
	require.Error(t, err)

	has, err := kv.Has(key)
	require.NoError(t, err)
	require.True(t, has, "a transient failure must not delete live mappings")

	// The mapping still supports a clean restart.
	db2, err := New(testConfig(dir), kv)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db2.Close() })
	require.Equal(t, ethRoot, db2.tree.ethRoot)
}

// TestRevisionsInMemoryValidated pins that a too-small window is rejected
// (0 would silently disable root-map pruning).
func TestRevisionsInMemoryValidated(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.RevisionsInMemory = 0
	_, err := New(cfg, rawdb.NewMemoryDatabase())
	require.ErrorContains(t, err, "RevisionsInMemory")
}

// TestStateAccessorWiring covers the production entry point (P8): tries are
// obtained through state.Database, including storage tries and copies.
func TestStateAccessorWiring(t *testing.T) {
	db, _ := newTestDB(t)

	ethRoot := blockHash(0xF4)
	slot := []byte("k")
	commitBlock(t, db, types.EmptyRootHash, ethRoot, common.Hash{}, blockHash(1), 0, func(tr *accountTrie) {
		require.NoError(t, tr.UpdateAccount(addr(2), account(1)))
		require.NoError(t, tr.UpdateStorage(addr(2), slot, []byte("v")))
	})

	accessor := NewStateAccessor(nil, db)
	trie, err := accessor.OpenTrie(ethRoot)
	require.NoError(t, err)

	storage, err := accessor.OpenStorageTrie(ethRoot, addr(2), types.EmptyRootHash, trie)
	require.NoError(t, err)
	got, err := storage.GetStorage(addr(2), slot)
	require.NoError(t, err)
	require.Equal(t, []byte("v"), got)

	// Account tries copy; storage tries must be re-opened (nil by contract).
	require.NotNil(t, accessor.CopyTrie(trie))
	require.Nil(t, accessor.CopyTrie(storage))
}
