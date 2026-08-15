// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

// Package qmdb integrates Commonware's QMDB (via github.com/qusuyan/qmdb-ffi)
// as a coreth state scheme, mirroring the firewood adapter's shape.
//
// QMDB roots are opaque commitments, NOT Ethereum MPT roots. Coreth speaks
// eth (header) roots everywhere, so this adapter owns the translation: live
// proposals carry both identities (the qmdb root at creation, the eth root
// once RegisterRoot binds it at verify time), and committed roots are mapped
// through a durable ethRoot‖blockHash → qmdbRoot table in the chain KV store.
// See qmdb-ffi/docs/03-avax-integration.md for the full design.
package qmdb

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	ffi "github.com/qusuyan/qmdb-ffi"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/ethdb"
	"github.com/ava-labs/libevm/libevm/stateconf"
	"github.com/ava-labs/libevm/log"
	"github.com/ava-labs/libevm/metrics"
	"github.com/ava-labs/libevm/trie/trienode"
	"github.com/ava-labs/libevm/trie/triestate"
	"github.com/ava-labs/libevm/triedb"
	"github.com/ava-labs/libevm/triedb/database"
)

const qmdbDir = "qmdb"

// rootMapPrefix prefixes the durable ethRoot‖blockHash → qmdbRoot entries in
// the chain KV store (docs/03 section 1: written at RegisterRoot/verify time,
// strictly before the corresponding qmdb commit can run).
var rootMapPrefix = []byte("qmdb-root-")

var (
	_ triedb.DBConstructor = TrieDBConfig{}.BackendConstructor
	_ triedb.DBOverride    = (*TrieDB)(nil)

	hashCount              = metrics.GetOrRegisterCounter("qmdb/triedb/hash/count", nil)
	hashTimer              = metrics.GetOrRegisterCounter("qmdb/triedb/hash/time", nil)
	commitCount            = metrics.GetOrRegisterCounter("qmdb/triedb/commit/count", nil)
	commitTimer            = metrics.GetOrRegisterCounter("qmdb/triedb/commit/time", nil)
	proposeOnDiskCount     = metrics.GetOrRegisterCounter("qmdb/triedb/propose/disk/count", nil)
	proposeOnProposeCount  = metrics.GetOrRegisterCounter("qmdb/triedb/propose/proposal/count", nil)
	explicitlyDroppedCount = metrics.GetOrRegisterCounter("qmdb/triedb/drop/count", nil)
	pruneCount             = metrics.GetOrRegisterCounter("qmdb/triedb/prune/count", nil)

	errNoProposalFound         = errors.New("no proposal found")
	errUnexpectedProposalFound = errors.New("unexpected proposal found")
	errAmbiguousProposal       = errors.New("ambiguous proposal selection")
	errArchiveUnsupported      = errors.New("archive mode is not supported for QMDB")
	errUnreconciledState       = errors.New("qmdb state does not match the persisted root map")
)

// TrieDB is a triedb.DBOverride implementation backed by QMDB.
// It acts as a HashDB for backwards compatibility with most blockchain code.
type TrieDB struct {
	proposals

	// QMDB is the underlying database, exported read-only (consumers must
	// not close it).
	QMDB *ffi.Database

	// kv is the chain KV store holding the durable root-translation map.
	kv ethdb.Database

	// revisionsInMemory bounds the persisted root map (docs/03 section 1).
	revisionsInMemory uint
	committedKeys     [][][]byte

	// Prune scheduling (docs/03 section 3.6).
	pruneInterval     uint64
	commitsSincePrune uint64
	pruneInFlight     atomic.Bool
}

type proposals struct {
	sync.Mutex

	// byStateRoot indexes live proposals by their native qmdb root.
	byStateRoot map[common.Hash][]*proposal
	// byEthRoot indexes live proposals by their bound eth root (set at
	// RegisterRoot). An eth root can map to several distinct qmdb states
	// (state-empty blocks share the parent's eth root).
	byEthRoot map[common.Hash][]*proposal
	// byBlockHash resolves the proposal Update bound to a block.
	byBlockHash map[common.Hash]*proposal
	// tree is the committed on-disk layer (root of the proposal tree).
	tree *proposal
	// possible stages candidate proposals between accountTrie.Hash() and
	// TrieDB.Update, as a list per parent block hash: candidates proposed
	// from different qmdb parents (same eth root) have different qmdb roots.
	possible map[common.Hash][]*proposal
}

// A proposal carries a QMDB FFI proposal (Rust-owned memory). The meta/handle
// split keeps the tree free of handle references so GC finalizers can free
// abandoned proposals.
type proposal struct {
	*proposalMeta
	handle *ffi.Proposal
}

type proposalMeta struct {
	parent      *proposalMeta
	children    []*proposalMeta
	blockHashes map[common.Hash]struct{}
	// root is the native qmdb root (known at propose time).
	root common.Hash
	// ethRoot is the block's eth (header) root, zero until RegisterRoot
	// binds it at verify time.
	ethRoot common.Hash
	height  uint64
}

// TrieDBConfig configures the QMDB triedb backend.
type TrieDBConfig struct {
	DatabaseDir       string
	CacheSizeBytes    uint
	RevisionsInMemory uint // must be >= 2
	// PruneInterval is the number of accepted commits between qmdb prune
	// calls (0 disables scheduled pruning).
	PruneInterval uint64
	// Archive requests unbounded revision retention, which QMDB does not
	// support: New rejects it.
	Archive bool
}

// DefaultConfig returns a sensible TrieDBConfig with the given directory.
func DefaultConfig(dir string) TrieDBConfig {
	return TrieDBConfig{
		DatabaseDir:       dir,
		CacheSizeBytes:    1024 * 1024, // 1MB
		RevisionsInMemory: 100,
		PruneInterval:     4096,
	}
}

// BackendConstructor implements the [triedb.DBConstructor] interface.
// Any error during creation will cause the program to exit.
func (c TrieDBConfig) BackendConstructor(kv ethdb.Database) triedb.DBOverride {
	db, err := New(c, kv)
	if err != nil {
		log.Crit("creating qmdb database", "error", err)
	}
	return db
}

// New creates a new QMDB-backed TrieDB. The chain KV store is used for the
// durable root-translation map and for first-boot crash detection.
func New(config TrieDBConfig, kv ethdb.Database) (*TrieDB, error) {
	if config.Archive {
		return nil, errArchiveUnsupported
	}
	if config.RevisionsInMemory < 2 {
		return nil, fmt.Errorf("RevisionsInMemory must be at least 2, got %d", config.RevisionsInMemory)
	}
	if err := validateDir(config.DatabaseDir); err != nil {
		return nil, err
	}
	path := filepath.Join(config.DatabaseDir, qmdbDir)

	db, err := openFFI(path, config, false)
	if err != nil {
		return nil, fmt.Errorf("opening database: %w", err)
	}

	// First-boot crash recovery (docs/03 section 1): the qmdb genesis commit
	// precedes the rawdb genesis writes. A crash in between leaves qmdb
	// non-fresh while the chain KV has no canonical genesis; the fresh-DB
	// alias has expired, so the deterministic genesis re-run would fail.
	// Truncate and start over (also clearing the root map).
	if kv != nil && db.Root() != ffi.EmptyRoot && rawdb.ReadCanonicalHash(kv, 0) == (common.Hash{}) {
		log.Warn("qmdb state exists but genesis never landed durably; truncating for a clean genesis re-run")
		if err := db.Close(context.Background()); err != nil {
			return nil, fmt.Errorf("closing qmdb before truncate: %w", err)
		}
		if err := clearRootMap(kv); err != nil {
			return nil, fmt.Errorf("clearing root map: %w", err)
		}
		db, err = openFFI(path, config, true)
		if err != nil {
			return nil, fmt.Errorf("reopening truncated database: %w", err)
		}
	}

	t := &TrieDB{
		QMDB:              db,
		kv:                kv,
		revisionsInMemory: config.RevisionsInMemory,
		pruneInterval:     config.PruneInterval,
		proposals: proposals{
			byStateRoot: make(map[common.Hash][]*proposal),
			byEthRoot:   make(map[common.Hash][]*proposal),
			byBlockHash: make(map[common.Hash]*proposal),
			possible:    make(map[common.Hash][]*proposal),
		},
	}

	initialRoot := common.Hash(db.Root())
	tree := &proposal{
		proposalMeta: &proposalMeta{
			root:        initialRoot,
			blockHashes: map[common.Hash]struct{}{{}: {}},
			height:      0,
		},
	}
	if initialRoot == common.Hash(ffi.EmptyRoot) {
		// Fresh database: the eth identity is the MPT empty root (the same
		// bytes — ffi.EmptyRoot is deliberately Ethereum's constant).
		tree.ethRoot = types.EmptyRootHash
	} else if kv != nil {
		// Startup reconciliation (docs/03 section 1): the committed tip must
		// be covered by a persisted entry, which seeds its eth identity.
		ethRoot, blockHash, err := t.reconcileRootMap(initialRoot)
		if err != nil {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			runtime.GC()
			_ = db.Close(closeCtx)
			closeCancel()
			return nil, err
		}
		tree.ethRoot = ethRoot
		tree.blockHashes = map[common.Hash]struct{}{blockHash: {}}
	}
	t.tree = tree
	return t, nil
}

func openFFI(path string, config TrieDBConfig, truncate bool) (*ffi.Database, error) {
	options := []ffi.Option{
		ffi.WithNodeCacheSizeInBytes(config.CacheSizeBytes),
		ffi.WithRevisions(config.RevisionsInMemory),
	}
	if truncate {
		options = append(options, ffi.WithTruncate(true))
	}
	return ffi.New(path, ffi.EthereumNodeHashing, options...)
}

// reconcileRootMap scans the persisted root map, drops entries whose qmdb
// revision no longer resolves, and returns the identity of the entry covering
// the current tip. The caller holds no locks (New only).
func (t *TrieDB) reconcileRootMap(tip common.Hash) (ethRoot, blockHash common.Hash, err error) {
	it := t.kv.NewIterator(rootMapPrefix, nil)
	defer it.Release()

	var (
		stale    [][]byte
		probeErr error
	)
	found := false
	for it.Next() {
		key := it.Key()
		if len(key) != len(rootMapPrefix)+2*common.HashLength || len(it.Value()) != common.HashLength {
			log.Warn("dropping malformed qmdb root-map entry", "key", key)
			stale = append(stale, append([]byte{}, key...))
			continue
		}
		qmdbRoot := common.BytesToHash(it.Value())
		rev, revErr := t.QMDB.Revision(ffi.Hash(qmdbRoot))
		if revErr != nil {
			// Only a definitive "gone" answer justifies dropping the row,
			// and only after the tip has been located: a transient probe
			// failure on the tip's own entry would otherwise turn a
			// retryable startup error into a permanent one.
			if errors.Is(revErr, ffi.ErrRevisionNotFound) {
				stale = append(stale, append([]byte{}, key...))
			} else {
				// Keep the cause: reporting "no mapping" for a transient
				// probe failure would point at data loss that did not
				// happen.
				probeErr = revErr
			}
			continue
		}
		// Release the handle immediately: a retained revision holds a
		// keep-alive lease that would stall Close.
		_ = rev.Drop()
		if qmdbRoot == tip {
			ethRoot = common.BytesToHash(key[len(rootMapPrefix) : len(rootMapPrefix)+common.HashLength])
			blockHash = common.BytesToHash(key[len(rootMapPrefix)+common.HashLength:])
			found = true
		}
	}
	if err := it.Error(); err != nil {
		return common.Hash{}, common.Hash{}, fmt.Errorf("iterating root map: %w", err)
	}
	if !found {
		if probeErr != nil {
			return common.Hash{}, common.Hash{}, fmt.Errorf(
				"%w: tip %s not covered by the persisted root map (last probe error: %v)",
				errUnreconciledState, tip.Hex(), probeErr)
		}
		return common.Hash{}, common.Hash{}, fmt.Errorf("%w: tip %s has no persisted eth-root mapping", errUnreconciledState, tip.Hex())
	}
	// The tip is covered: it is now safe to drop the unusable rows.
	for _, key := range stale {
		_ = t.kv.Delete(key)
	}
	return ethRoot, blockHash, nil
}

func rootMapKey(ethRoot, blockHash common.Hash) []byte {
	key := make([]byte, 0, len(rootMapPrefix)+2*common.HashLength)
	key = append(key, rootMapPrefix...)
	key = append(key, ethRoot.Bytes()...)
	key = append(key, blockHash.Bytes()...)
	return key
}

func clearRootMap(kv ethdb.Database) error {
	it := kv.NewIterator(rootMapPrefix, nil)
	defer it.Release()
	for it.Next() {
		if err := kv.Delete(append([]byte{}, it.Key()...)); err != nil {
			return err
		}
	}
	return it.Error()
}

// validateDir ensures that the given directory exists and is a directory.
func validateDir(dir string) error {
	if dir == "" {
		return errors.New("chain data directory must be set")
	}
	switch info, err := os.Stat(dir); {
	case os.IsNotExist(err):
		log.Info("Database directory not found, creating", "path", dir)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("creating database directory: %w", err)
		}
	case err != nil:
		return fmt.Errorf("os.Stat() on database directory: %w", err)
	case !info.IsDir():
		return fmt.Errorf("database directory path is not a directory: %q", dir)
	}
	return nil
}

// SetHashAndHeight sets the committed block hash and height in memory.
// Called at startup when the database is non-empty (restart).
func (t *TrieDB) SetHashAndHeight(blockHash common.Hash, height uint64) {
	t.Lock()
	defer t.Unlock()
	clear(t.tree.blockHashes)
	t.tree.blockHashes[blockHash] = struct{}{}
	t.tree.height = height
}

// RegisterRoot binds a verified block's eth (header) root to the proposal
// selected for its block hash at Update time, and durably persists the
// ethRoot‖blockHash → qmdbRoot entry BEFORE any commit of that proposal can
// run (docs/03 section 1: the map-entry-before-commit invariant). The
// backendRoot argument is advisory (the caller's statedb.Commit return may
// belong to a different candidate of the same staging invocation).
func (t *TrieDB) RegisterRoot(ethRoot, blockHash, _ common.Hash) error {
	t.Lock()
	defer t.Unlock()

	p, ok := t.byBlockHash[blockHash]
	if !ok {
		// The genesis commit registers against the committed tree after its
		// proposal was already promoted (or the block hash aliases the tree
		// after a restart re-registration).
		if _, isTree := t.tree.blockHashes[blockHash]; isTree {
			// Restart re-registration: SetHashAndHeight seeded the same
			// block hash reconciliation found, so this Put overwrites the
			// tip's existing key rather than adding one. It is therefore
			// intentionally not enqueued for age-out (the key is already
			// tracked, or is cleaned by the next startup reconciliation).
			t.tree.ethRoot = ethRoot
			return t.persistRootEntry(ethRoot, blockHash, t.tree.root)
		}
		return fmt.Errorf("%w: no proposal bound to block %s", errNoProposalFound, blockHash.Hex())
	}

	if p.ethRoot == (common.Hash{}) {
		p.ethRoot = ethRoot
		t.byEthRoot[ethRoot] = append(t.byEthRoot[ethRoot], p)
	} else if p.ethRoot != ethRoot {
		return fmt.Errorf("%w: block %s already bound to eth root %s, got %s",
			errUnexpectedProposalFound, blockHash.Hex(), p.ethRoot.Hex(), ethRoot.Hex())
	}
	return t.persistRootEntry(ethRoot, blockHash, p.root)
}

// persistRootEntry writes the eth→qmdb mapping. The write goes through the
// chain KV's normal path (no explicit fsync): it is ordered before the
// corresponding qmdb commit, which is what the map-entry-before-commit
// invariant needs, but a machine-level crash can still lose it. Recovery
// treats an unmapped tip as fatal-at-startup rather than silently wrong
// (docs/03 section 1); commit metadata would make the two atomic (deviation 8).
func (t *TrieDB) persistRootEntry(ethRoot, blockHash, qmdbRoot common.Hash) error {
	if t.kv == nil {
		return nil
	}
	if err := t.kv.Put(rootMapKey(ethRoot, blockHash), qmdbRoot.Bytes()); err != nil {
		return fmt.Errorf("persisting qmdb root map entry: %w", err)
	}
	return nil
}

// Scheme returns [rawdb.HashScheme] to avoid the slow-deletion path in
// libevm's StateDB (the same deliberate lie as firewood).
func (*TrieDB) Scheme() string {
	return rawdb.HashScheme
}

// Initialized checks whether a non-empty genesis block has been written.
// The root argument is ignored (it is an eth root; freshness is a qmdb fact).
func (t *TrieDB) Initialized(common.Hash) bool {
	return t.QMDB.Root() != ffi.EmptyRoot
}

// Size is a no-op: QMDB manages its own storage.
func (*TrieDB) Size() (common.StorageSize, common.StorageSize) {
	return 0, 0
}

// Reference is a no-op: proposals are referenced at creation.
func (*TrieDB) Reference(common.Hash, common.Hash) {}

// Dereference is a no-op: losing proposals are removed at commit cleanup.
func (*TrieDB) Dereference(common.Hash) {}

// Cap is a no-op.
func (*TrieDB) Cap(common.StorageSize) error {
	return nil
}

// Close closes the database. Safe to call multiple times.
func (t *TrieDB) Close() error {
	p := &t.proposals
	p.Lock()
	defer p.Unlock()

	if p.tree == nil {
		return nil // already closed
	}
	for _, child := range p.tree.children {
		p.removeProposalAndChildren(child)
	}
	p.tree = nil
	p.byStateRoot = nil
	p.byEthRoot = nil
	p.byBlockHash = nil
	p.possible = nil

	// Revisions held by account tries (one per opened trie) keep a lease on
	// the database and are released by GC cleanups, so nudge the collector
	// before waiting: without it Close would block for the full timeout
	// whenever any trie is still unreferenced-but-uncollected.
	runtime.GC()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := t.QMDB.Close(ctx); err != nil {
		// A second collection catches tries that became unreachable while
		// the first close attempt was waiting.
		runtime.GC()
		ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel2()
		return t.QMDB.Close(ctx2)
	}
	return nil
}

// Update binds a staged proposal to a block. The root argument is advisory:
// selection is by parent block hash, preferring an exact qmdb-root match and
// accepting a sole candidate otherwise (the state-empty aliasing case, where
// statedb.Commit's root may belong to a different candidate of the same
// staging invocation). Multiple candidates with no root match is an error.
//
// Unlike HashDB/PathDB, Update and Commit run even when state is unchanged.
func (t *TrieDB) Update(root, parent common.Hash, height uint64, _ *trienode.MergedNodeSet, _ *triestate.Set, opts ...stateconf.TrieDBUpdateOption) error {
	parentBlockHash, blockHash, ok := stateconf.ExtractTrieDBUpdatePayload(opts...)
	if !ok {
		return fmt.Errorf("no block hash provided for block %d", height)
	}

	t.proposals.Lock()
	defer t.proposals.Unlock()

	p, err := t.selectStaged(parentBlockHash, root)
	// Genesis-test edge (ported from firewood, with the nil-deref guarded):
	// committing on top of an empty genesis whose real parent hash was not
	// staged.
	if err != nil && height == 1 && parent == types.EmptyRootHash {
		if fallback, fbErr := t.selectStaged(common.Hash{}, root); fbErr == nil {
			p = fallback
			err = nil
			p.height = 1
			p.parent.blockHashes[parentBlockHash] = struct{}{}
		}
	}
	if err != nil {
		return fmt.Errorf("%w for block %d, root %s, hash %s: %w", errNoProposalFound, height, root.Hex(), blockHash.Hex(), err)
	}

	// Identical-proposal dedup (reorgs; coincidental identical siblings).
	if t.proposals.exists(p.root, blockHash, parentBlockHash) {
		clear(t.possible)
		return nil
	}
	switch {
	// The parent identity check runs in eth-root space when the parent's
	// identity is known (zero = never registered, e.g. adapter unit tests
	// driving Update directly).
	case p.parent.ethRoot != (common.Hash{}) && p.parent.ethRoot != parent:
		return fmt.Errorf("%w: expected parent eth root %#x, got %#x", errUnexpectedProposalFound, parent, p.parent.ethRoot)
	case p.height != height:
		return fmt.Errorf("%w: expected height %d, got %d", errUnexpectedProposalFound, height, p.height)
	}

	p.parent.children = append(p.parent.children, p.proposalMeta)
	t.proposals.byStateRoot[p.root] = append(t.proposals.byStateRoot[p.root], p)
	t.proposals.byBlockHash[blockHash] = p
	p.blockHashes[blockHash] = struct{}{}
	clear(t.possible)
	return nil
}

// selectStaged picks the staged candidate for the parent block hash,
// preferring an exact qmdb-root match. The proposals lock must be held.
// A failed selection leaves `possible` intact (retry with corrected
// parameters recovers, as in firewood).
func (t *TrieDB) selectStaged(parentBlockHash, root common.Hash) (*proposal, error) {
	entries := t.possible[parentBlockHash]
	if len(entries) == 0 {
		return nil, errNoProposalFound
	}
	for _, p := range entries {
		if p.root == root {
			return p, nil
		}
	}
	if len(entries) == 1 {
		return entries[0], nil
	}
	return nil, fmt.Errorf("%w: %d staged candidates for parent %s, none matching root %s",
		errAmbiguousProposal, len(entries), parentBlockHash.Hex(), root.Hex())
}

// exists reports whether an identical proposal is already tracked, updating
// block-hash aliases as needed. The proposals lock must be held.
func (ps *proposals) exists(root, block, parentBlock common.Hash) bool {
	proposals, ok := ps.byStateRoot[root]
	if !ok {
		return false
	}
	for _, p := range proposals {
		if _, ok := p.blockHashes[block]; ok {
			log.Debug("proposal already exists", "root", root.Hex(), "parentBlock", parentBlock.Hex(), "block", block.Hex())
			return true
		}
		if _, ok := p.parent.blockHashes[parentBlock]; ok {
			log.Debug("proposal already exists, updating hash", "root", root.Hex(), "parentBlock", parentBlock.Hex(), "block", block.Hex())
			p.blockHashes[block] = struct{}{}
			ps.byBlockHash[block] = p
			return true
		}
	}
	return false
}

// Commit persists a proposal as a revision. The root argument may be in
// either root space: the native qmdb index is consulted first (the
// reprocessState per-root loop passes backend roots), then eth-root
// translation with the parent==tree filter (AcceptTrie passes header roots;
// Commit never sees a block hash, so the filter disambiguates — competing
// identical siblings have already collapsed via exists()).
func (t *TrieDB) Commit(root common.Hash, report bool) error {
	start := time.Now()
	defer func() {
		commitTimer.Inc(time.Since(start).Milliseconds())
		commitCount.Inc(1)
	}()

	t.proposals.Lock()
	defer t.proposals.Unlock()

	p, err := t.proposals.findProposalToCommitWhenLocked(root)
	if err != nil {
		return err
	}

	commitErr := p.handle.Commit()
	// The FFI consumes the handle even on error: the proposal is dead either
	// way (docs/02: a failed Commit leaves the handle unusable). Detach it
	// (and its subtree) from the tree and every index before returning, or a
	// later Drop would fault on the nil handle.
	p.handle = nil
	if commitErr != nil {
		t.discardDeadProposal(p)
		return fmt.Errorf("committing proposal %s: %w", root.Hex(), commitErr)
	}

	// Post-commit verification runs against the proposal's OWN qmdb root:
	// the argument may be an eth root.
	newRoot := common.Hash(t.QMDB.Root())
	if newRoot != p.root {
		// The commit APPLIED (on-disk state moved) but landed on an
		// unexpected root: the in-memory tree can no longer describe the
		// database. Rewinding here would let a sibling commit an orphaned
		// branch — undetectable corruption per the FFI contract — so this
		// is fatal rather than recoverable.
		log.Crit("qmdb root after commit does not match the committed proposal",
			"got", newRoot, "want", p.root)
	}

	logFn := log.Debug
	if report {
		logFn = log.Info
	}
	logFn("Persisted proposal to qmdb database", "ethRoot", p.ethRoot, "qmdbRoot", p.root)

	t.cleanupCommittedProposal(p)
	t.recordCommittedForMapPruning(p)
	t.maybeSchedulePrune()
	return nil
}

// recordCommittedForMapPruning keeps the persisted root map bounded by the
// revision window: entries older than the window can never resolve, so they
// are deleted as they age out instead of accumulating until the next
// startup scan. The proposals lock must be held.
func (t *TrieDB) recordCommittedForMapPruning(p *proposal) {
	if t.kv == nil || t.revisionsInMemory == 0 {
		return
	}
	// A proposal can carry several registered block-hash aliases, each with
	// its own persisted key: age the whole group out together.
	group := make([][]byte, 0, len(p.blockHashes))
	for h := range p.blockHashes {
		group = append(group, rootMapKey(p.ethRoot, h))
	}
	t.committedKeys = append(t.committedKeys, group)
	if uint(len(t.committedKeys)) <= t.revisionsInMemory {
		return
	}
	stale := t.committedKeys[0]
	t.committedKeys = t.committedKeys[1:]
	for _, key := range stale {
		if err := t.kv.Delete(key); err != nil {
			log.Debug("pruning qmdb root-map entry", "err", err)
		}
	}
}

// discardDeadProposal unlinks a proposal whose handle is gone (a failed or
// mismatched commit) together with its subtree. The proposals lock must be
// held.
func (ps *proposals) discardDeadProposal(p *proposal) {
	if parent := p.parent; parent != nil {
		for i, child := range parent.children {
			if child == p.proposalMeta {
				parent.children = append(parent.children[:i], parent.children[i+1:]...)
				break
			}
		}
	}
	ps.removeProposalAndChildren(p.proposalMeta)
}

func (ps *proposals) findProposalToCommitWhenLocked(root common.Hash) (*proposal, error) {
	// Native qmdb-root space first (reprocessState path).
	if p, err := ps.committableFrom(ps.byStateRoot[root]); err != nil {
		return nil, err
	} else if p != nil {
		return p, nil
	}
	// Eth-root translation (AcceptTrie path).
	if p, err := ps.committableFrom(ps.byEthRoot[root]); err != nil {
		return nil, err
	} else if p != nil {
		return p, nil
	}
	return nil, fmt.Errorf("committable proposal not found for %d:%#x", ps.tree.height+1, root)
}

func (ps *proposals) committableFrom(candidates []*proposal) (*proposal, error) {
	var candidate *proposal
	for _, p := range candidates {
		if p.parent != ps.tree.proposalMeta {
			continue
		}
		if candidate != nil && candidate != p {
			return nil, fmt.Errorf("multiple committable proposals found")
		}
		candidate = p
	}
	return candidate, nil
}

// maybeSchedulePrune fires an async qmdb prune every PruneInterval commits.
// Async only moves the prune off the accept goroutine: it still serializes
// with Propose/Commit on the FFI commitLock, so the next block may stall
// behind it (docs/03 section 3.6 documents the trade-off).
func (t *TrieDB) maybeSchedulePrune() {
	if t.pruneInterval == 0 {
		return
	}
	t.commitsSincePrune++
	if t.commitsSincePrune < t.pruneInterval {
		return
	}
	if !t.pruneInFlight.CompareAndSwap(false, true) {
		return // previous prune still running; retry next commit
	}
	t.commitsSincePrune = 0
	go func() {
		defer t.pruneInFlight.Store(false)
		if err := t.QMDB.Prune(); err != nil {
			log.Error("qmdb prune failed", "error", err)
			return
		}
		pruneCount.Inc(1)
	}()
}

// createProposal creates one proposal from the given parent layer.
func (t *TrieDB) createProposal(parent *proposal, ops []ffi.BatchOp) (*proposal, error) {
	propose := t.QMDB.Propose
	if h := parent.handle; h != nil {
		propose = h.Propose
		proposeOnProposeCount.Inc(1)
	} else {
		proposeOnDiskCount.Inc(1)
	}
	handle, err := propose(ops)
	if err != nil {
		return nil, fmt.Errorf("create proposal from parent %s: %w", parent.root.Hex(), err)
	}

	// Genesis edge: detection keys on the parent's ETH identity (the qmdb
	// tree root is never the MPT empty constant after any commit; comparing
	// backend roots here would misfire — docs/03 section 3 port fix (b)).
	block := parent.height + 1
	if _, ok := parent.blockHashes[common.Hash{}]; ok && parent.ethRoot == types.EmptyRootHash {
		block = 0
	}

	p := &proposal{
		handle: handle,
		proposalMeta: &proposalMeta{
			blockHashes: make(map[common.Hash]struct{}),
			parent:      parent.proposalMeta,
			height:      block,
		},
	}
	p.root = common.Hash(handle.Root())
	return p, nil
}

// cleanupCommittedProposal promotes the committed proposal to the tree root
// and drops every losing branch.
func (ps *proposals) cleanupCommittedProposal(p *proposal) {
	oldChildren := ps.tree.children
	ps.tree = p
	ps.tree.parent = nil
	ps.tree.handle = nil

	ps.removeProposalFromMaps(p.proposalMeta, false)
	for _, child := range oldChildren {
		if child != p.proposalMeta {
			ps.removeProposalAndChildren(child)
		}
	}
}

func (ps *proposals) removeProposalAndChildren(p *proposalMeta) {
	for _, child := range p.children {
		ps.removeProposalAndChildren(child)
	}
	ps.removeProposalFromMaps(p, true)
}

// removeProposalFromMaps removes the proposal from every index; the Rust
// memory is explicitly freed if drop is true. The proposals lock must be
// held.
func (ps *proposals) removeProposalFromMaps(meta *proposalMeta, drop bool) {
	removeFrom := func(m map[common.Hash][]*proposal, key common.Hash) {
		list := m[key]
		for i, p := range list {
			if p.proposalMeta == meta {
				if drop {
					// A committed (or failed-commit) proposal has no handle.
					if p.handle != nil {
						explicitlyDroppedCount.Inc(1)
						if err := p.handle.Drop(); err != nil {
							log.Error("while dropping proposal", "root", meta.root, "height", meta.height, "err", err)
						}
					}
					drop = false // never double-drop via the second index
				}
				list[i] = list[len(list)-1]
				list[len(list)-1] = nil
				list = list[:len(list)-1]
				break
			}
		}
		if len(list) == 0 {
			delete(m, key)
		} else {
			m[key] = list
		}
	}
	removeFrom(ps.byStateRoot, meta.root)
	if meta.ethRoot != (common.Hash{}) {
		removeFrom(ps.byEthRoot, meta.ethRoot)
	}
	for blockHash := range meta.blockHashes {
		if ps.byBlockHash[blockHash] != nil && ps.byBlockHash[blockHash].proposalMeta == meta {
			delete(ps.byBlockHash, blockHash)
		}
	}
}

// createProposals stages a proposal from every candidate parent matching the
// parent ETH root and returns one candidate's qmdb root (content-correct for
// all of them; the binding to a block happens at Update).
func (t *TrieDB) createProposals(parentRoot common.Hash, ops []ffi.BatchOp) (common.Hash, error) {
	start := time.Now()
	defer func() {
		hashTimer.Inc(time.Since(start).Milliseconds())
		hashCount.Inc(1)
	}()

	t.proposals.Lock()
	defer t.proposals.Unlock()

	var (
		count int
		root  common.Hash
	)
	stage := func(parent *proposal) error {
		p, err := t.createProposal(parent, ops)
		if err != nil {
			return fmt.Errorf("proposing from parent %s: %w", parentRoot.Hex(), err)
		}
		if root == (common.Hash{}) {
			root = p.root
		}
		for parentHash := range parent.blockHashes {
			// Supersede an existing candidate with the same qmdb root
			// (firewood keyed `possible` by {parentBlockHash, root}); the
			// list only exists to hold candidates from DIFFERENT parents,
			// which have different roots. Appending blindly would let a
			// re-staged block accumulate duplicates and defeat the
			// sole-candidate fallback in selectStaged.
			replaced := false
			for i, existing := range t.possible[parentHash] {
				if existing.root == p.root {
					t.possible[parentHash][i] = p
					replaced = true
					break
				}
			}
			if !replaced {
				t.possible[parentHash] = append(t.possible[parentHash], p)
			}
		}
		count++
		return nil
	}

	if t.proposals.tree.ethRoot == parentRoot {
		if err := stage(t.proposals.tree); err != nil {
			return common.Hash{}, err
		}
	}
	for _, parent := range t.proposals.byEthRoot[parentRoot] {
		if err := stage(parent); err != nil {
			return common.Hash{}, err
		}
	}

	if count == 0 {
		return common.Hash{}, fmt.Errorf("no proposals found with parent root %s", parentRoot.Hex())
	}
	return root, nil
}

// Reader retrieves a node reader for the given ETH root, translating to qmdb
// state: the committed tree, live proposals, the persisted root map, and
// finally a raw pass-through (which serves the fresh-DB genesis alias).
func (t *TrieDB) Reader(root common.Hash) (database.Reader, error) {
	// Try every known translation (newest first), then the root as given —
	// which serves the fresh-DB genesis alias. A candidate whose revision no
	// longer resolves must not shadow a good one, so failures are skipped
	// (and stale KV entries deleted) rather than returned.
	var lastErr error
	for _, candidate := range t.translateRoots(root) {
		revision, err := t.QMDB.Revision(ffi.Hash(candidate.qmdbRoot))
		if err == nil {
			return &reader{revision: revision}, nil
		}
		lastErr = err
		// Deliberately NO self-healing here: a reorg can re-verify a block
		// and re-persist byte-identical bytes for a key this reader just
		// saw as gone, so no compare-before-delete can distinguish "still
		// stale" from "came back to life" — and deleting a live mapping
		// (the tip's especially) makes the next startup fatal. The map is
		// already bounded by recordCommittedForMapPruning and cleaned by
		// reconcileRootMap at startup.
	}
	revision, err := t.QMDB.Revision(ffi.Hash(root))
	if err != nil {
		if lastErr != nil {
			return nil, fmt.Errorf("retrieve revision at root %s: %w", root.Hex(), lastErr)
		}
		return nil, fmt.Errorf("retrieve revision at root %s: %w", root.Hex(), err)
	}
	return &reader{revision: revision}, nil
}

// rootCandidate is a possible qmdb root for an eth root, plus the KV key it
// came from (nil for in-memory sources).
type rootCandidate struct {
	qmdbRoot common.Hash
	kvKey    []byte
}

// translateRoots returns every qmdb root the adapter associates with an eth
// root, newest-first: live proposals (most recent binding first), the
// committed tree, then persisted map entries. Callers try them in order.
func (t *TrieDB) translateRoots(ethRoot common.Hash) []rootCandidate {
	var candidates []rootCandidate

	t.Lock()
	if t.tree != nil {
		if list := t.byEthRoot[ethRoot]; len(list) > 0 {
			for i := len(list) - 1; i >= 0; i-- {
				candidates = append(candidates, rootCandidate{qmdbRoot: list[i].root})
			}
		}
		if t.tree.ethRoot == ethRoot {
			candidates = append(candidates, rootCandidate{qmdbRoot: t.tree.root})
		}
	}
	t.Unlock()

	// Persisted map: recently committed roots (restart, deep readers).
	if t.kv != nil {
		it := t.kv.NewIterator(append(append([]byte{}, rootMapPrefix...), ethRoot.Bytes()...), nil)
		defer it.Release()
		for it.Next() {
			if len(it.Value()) != common.HashLength {
				continue
			}
			candidates = append(candidates, rootCandidate{
				qmdbRoot: common.BytesToHash(it.Value()),
				kvKey:    append([]byte{}, it.Key()...),
			})
		}
	}
	return candidates
}

// reader implements database.Reader over a qmdb revision.
type reader struct {
	revision *ffi.Revision
}

// Node retrieves the value for the given raw key ("path" is the adapter's
// flat key, not an MPT path). Absent keys return (nil, nil).
func (r *reader) Node(_ common.Hash, path []byte, _ common.Hash) ([]byte, error) {
	return r.revision.Get(path)
}

// encodeGeneration encodes a storage generation for the key layout.
func encodeGeneration(g uint64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], g)
	return buf[:]
}
