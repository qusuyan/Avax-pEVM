// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package qmdb

import (
	"errors"
	"maps"
	"slices"

	ffi "github.com/qusuyan/qmdb-ffi"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/crypto"
	"github.com/ava-labs/libevm/ethdb"
	"github.com/ava-labs/libevm/log"
	"github.com/ava-labs/libevm/rlp"
	"github.com/ava-labs/libevm/trie"
	"github.com/ava-labs/libevm/trie/trienode"
	"github.com/ava-labs/libevm/triedb/database"
)

var _ state.Trie = (*accountTrie)(nil)

// genKeyPrefix prefixes per-account storage-generation records. QMDB has no
// prefix deletion (unordered keyspace), so account deletion bumps a
// generation that is part of every storage key: old-generation slots become
// unreachable to every reader, and CREATE2 resurrection cannot resurrect
// them (qmdb-ffi/docs/01-rust-c-ffi.md section 10).
var genKeyPrefix = []byte("gen")

// accountTrie implements [state.Trie] over the flat QMDB keyspace, mirroring
// the firewood adapter with three deviations:
//  1. Storage keys are generation-qualified:
//     accountHash ‖ generation(8B BE) ‖ storageHash.
//  2. DeleteAccount deletes the account record and bumps the generation
//     (two O(1) ops) instead of a prefix delete.
//  3. NotifyResurrection (QMDB-only, no firewood counterpart) bumps the
//     generation WITHOUT deleting the record, for the destruct-then-recreate
//     case where statedb re-writes the record via UpdateAccount in the same
//     IntermediateRoot pass.
//
// The generation for an account is read through this trie's own reader (the
// parent-root view) — never the latest state — and cached per trie instance
// only (one parent root, one block).
//
// Note this is not concurrent safe.
type accountTrie struct {
	db         *TrieDB
	parentRoot common.Hash
	root       common.Hash
	reader     database.Reader
	dirtyKeys  map[string][]byte // dirty changes, keyed by generation-qualified keys
	updateOps  []ffi.BatchOp
	// gens caches per-account storage generations for this trie instance:
	// populated by read-through, overwritten by the staged bumps in
	// DeleteAccount and NotifyResurrection.
	gens       map[common.Hash]uint64
	hasChanges bool
}

func newAccountTrie(root common.Hash, db *TrieDB) (*accountTrie, error) {
	reader, err := db.Reader(root)
	if err != nil {
		return nil, err
	}
	return &accountTrie{
		db:         db,
		parentRoot: root,
		reader:     reader,
		dirtyKeys:  make(map[string][]byte),
		gens:       make(map[common.Hash]uint64),
		hasChanges: true, // allow computing the proposal hash for empty blocks
	}, nil
}

func genKey(accountHash []byte) []byte {
	key := make([]byte, 0, len(genKeyPrefix)+common.HashLength)
	key = append(key, genKeyPrefix...)
	key = append(key, accountHash...)
	return key
}

// generation returns the account's current storage generation as seen by
// this trie instance: the staged/cached value, else a read through the
// trie's own reader (absent = 0).
func (a *accountTrie) generation(accountHash common.Hash) (uint64, error) {
	if g, ok := a.gens[accountHash]; ok {
		return g, nil
	}
	raw, err := a.reader.Node(common.Hash{}, genKey(accountHash.Bytes()), common.Hash{})
	if err != nil {
		return 0, err
	}
	var g uint64
	if len(raw) == 8 {
		g = uint64(raw[0])<<56 | uint64(raw[1])<<48 | uint64(raw[2])<<40 | uint64(raw[3])<<32 |
			uint64(raw[4])<<24 | uint64(raw[5])<<16 | uint64(raw[6])<<8 | uint64(raw[7])
	}
	a.gens[accountHash] = g
	return g, nil
}

// storageKey builds the generation-qualified combined key for a storage slot.
func (a *accountTrie) storageKey(accountHash common.Hash, slotKey []byte) ([]byte, error) {
	g, err := a.generation(accountHash)
	if err != nil {
		return nil, err
	}
	storageHash := crypto.Keccak256Hash(slotKey).Bytes()
	key := make([]byte, 0, 2*common.HashLength+8)
	key = append(key, accountHash.Bytes()...)
	key = append(key, encodeGeneration(g)...)
	key = append(key, storageHash...)
	return key, nil
}

// GetAccount returns the state account associated with an address.
func (a *accountTrie) GetAccount(addr common.Address) (*types.StateAccount, error) {
	key := crypto.Keccak256Hash(addr.Bytes()).Bytes()

	if updateValue, exists := a.dirtyKeys[string(key)]; exists {
		// Empty indicates deletion. Invariant: all encoded values are
		// non-empty.
		if len(updateValue) == 0 {
			return nil, nil
		}
		account := new(types.StateAccount)
		err := rlp.DecodeBytes(updateValue, account)
		return account, err
	}

	accountBytes, err := a.reader.Node(common.Hash{}, key, common.Hash{})
	if err != nil {
		return nil, err
	}
	if accountBytes == nil {
		return nil, nil
	}
	account := new(types.StateAccount)
	err = rlp.DecodeBytes(accountBytes, account)
	return account, err
}

// GetStorage returns the value associated with a storage key.
func (a *accountTrie) GetStorage(addr common.Address, key []byte) ([]byte, error) {
	accountHash := crypto.Keccak256Hash(addr.Bytes())
	// If the account has been deleted (and not recreated), storage is gone.
	if val, exists := a.dirtyKeys[string(accountHash.Bytes())]; exists && len(val) == 0 {
		return nil, nil
	}

	combinedKey, err := a.storageKey(accountHash, key)
	if err != nil {
		return nil, err
	}

	if updateValue, exists := a.dirtyKeys[string(combinedKey)]; exists {
		if len(updateValue) == 0 {
			return nil, nil
		}
		_, decoded, _, err := rlp.Split(updateValue)
		return decoded, err
	}

	storageBytes, err := a.reader.Node(common.Hash{}, combinedKey, common.Hash{})
	if err != nil || storageBytes == nil {
		return nil, err
	}
	_, decoded, _, err := rlp.Split(storageBytes)
	return decoded, err
}

// UpdateAccount replaces or creates the state account for an address.
func (a *accountTrie) UpdateAccount(addr common.Address, account *types.StateAccount) error {
	key := crypto.Keccak256Hash(addr.Bytes()).Bytes()
	data, err := rlp.EncodeToBytes(account)
	if err != nil {
		return err
	}
	a.dirtyKeys[string(key)] = data
	a.updateOps = append(a.updateOps, ffi.Put(key, data))
	a.hasChanges = true
	return nil
}

// UpdateStorage replaces or creates a storage slot's value.
func (a *accountTrie) UpdateStorage(addr common.Address, key []byte, value []byte) error {
	accountHash := crypto.Keccak256Hash(addr.Bytes())
	combinedKey, err := a.storageKey(accountHash, key)
	if err != nil {
		return err
	}
	data, err := rlp.EncodeToBytes(value)
	if err != nil {
		return err
	}
	a.dirtyKeys[string(combinedKey)] = data
	a.updateOps = append(a.updateOps, ffi.Put(combinedKey, data))
	a.hasChanges = true
	return nil
}

// DeleteAccount removes the account record and bumps its storage generation:
// two O(1) ops replacing firewood's prefix delete. The staged generation is
// visible to subsequent storage operations on this trie instance (same-block
// CREATE2 resurrection keys under g+1).
func (a *accountTrie) DeleteAccount(addr common.Address) error {
	accountHash := crypto.Keccak256Hash(addr.Bytes())
	g, err := a.generation(accountHash)
	if err != nil {
		return err
	}
	key := accountHash.Bytes()
	a.dirtyKeys[string(key)] = nil
	a.updateOps = append(a.updateOps, ffi.Delete(key))

	newGen := encodeGeneration(g + 1)
	a.updateOps = append(a.updateOps, ffi.Put(genKey(key), newGen))
	a.gens[accountHash] = g + 1
	a.hasChanges = true
	return nil
}

// NotifyResurrection reports that an account was destroyed and re-created in
// the same block. libevm never calls DeleteAccount for that case, so without
// this the resurrected account would inherit its predecessor's storage.
// Bumping the generation makes the old slots unreachable; the method is
// QMDB-specific so no other backend's write stream is affected.
func (a *accountTrie) NotifyResurrection(addr common.Address) error {
	accountHash := crypto.Keccak256Hash(addr.Bytes())
	g, err := a.generation(accountHash)
	if err != nil {
		return err
	}
	newGen := encodeGeneration(g + 1)
	a.updateOps = append(a.updateOps, ffi.Put(genKey(accountHash.Bytes()), newGen))
	a.gens[accountHash] = g + 1
	a.hasChanges = true
	return nil
}

// DeleteStorage removes a storage slot's value.
func (a *accountTrie) DeleteStorage(addr common.Address, key []byte) error {
	accountHash := crypto.Keccak256Hash(addr.Bytes())
	combinedKey, err := a.storageKey(accountHash, key)
	if err != nil {
		return err
	}
	a.dirtyKeys[string(combinedKey)] = nil
	a.updateOps = append(a.updateOps, ffi.Delete(combinedKey))
	a.hasChanges = true
	return nil
}

// Hash returns the current root of the trie, creating (and staging) the
// candidate proposals. On error, the zero hash is returned.
func (a *accountTrie) Hash() common.Hash {
	hash, err := a.hash()
	if err != nil {
		log.Error("Failed to hash account trie", "error", err)
		return common.Hash{}
	}
	return hash
}

func (a *accountTrie) hash() (common.Hash, error) {
	if a.hasChanges {
		root, err := a.db.createProposals(a.parentRoot, a.updateOps)
		if err != nil {
			return common.Hash{}, err
		}
		a.root = root
		a.hasChanges = false
	}
	return a.root, nil
}

// Commit returns the trie root and an empty (non-nil) NodeSet; QMDB manages
// nodes internally.
func (a *accountTrie) Commit(bool) (common.Hash, *trienode.NodeSet, error) {
	hash, err := a.hash()
	if err != nil {
		return common.Hash{}, nil, err
	}
	return hash, trienode.NewNodeSet(common.Hash{}), nil
}

// UpdateContractCode is a no-op (code lives in rawdb).
func (*accountTrie) UpdateContractCode(common.Address, common.Hash, []byte) error {
	return nil
}

// GetKey returns nil (no preimages).
func (*accountTrie) GetKey([]byte) []byte {
	return nil
}

// NodeIterator is unsupported (QMDB is unordered).
func (*accountTrie) NodeIterator([]byte) (trie.NodeIterator, error) {
	return nil, errors.New("NodeIterator not implemented for QMDB")
}

// Prove is unsupported through this interface (QMDB has its own
// current-value proofs via the FFI, not MPT witness proofs).
func (*accountTrie) Prove([]byte, ethdb.KeyValueWriter) error {
	return errors.New("Prove not implemented for QMDB")
}

// Copy creates a deep copy of the trie. The reader (revision) is shared,
// read-only; the generation cache is deep-copied (staged bumps included).
func (a *accountTrie) Copy() *accountTrie {
	newTrie := &accountTrie{
		db:         a.db,
		parentRoot: a.parentRoot,
		root:       a.root,
		reader:     a.reader,
		hasChanges: a.hasChanges,
		dirtyKeys:  make(map[string][]byte, len(a.dirtyKeys)),
		updateOps:  slices.Clone(a.updateOps),
		gens:       maps.Clone(a.gens),
	}
	for k, v := range a.dirtyKeys {
		newTrie.dirtyKeys[k] = slices.Clone(v)
	}
	return newTrie
}
