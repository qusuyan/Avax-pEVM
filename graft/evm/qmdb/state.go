// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package qmdb

import (
	"fmt"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/state"
)

var _ state.Database = (*stateAccessor)(nil)

type stateAccessor struct {
	state.Database
	triedb *TrieDB
}

// NewStateAccessor wraps a state.Database so trie operations route to QMDB.
func NewStateAccessor(db state.Database, t *TrieDB) state.Database {
	return &stateAccessor{
		Database: db,
		triedb:   t,
	}
}

// OpenTrie opens the main account trie at the given ETH root.
func (s *stateAccessor) OpenTrie(root common.Hash) (state.Trie, error) {
	return newAccountTrie(root, s.triedb)
}

// OpenStorageTrie wraps the account trie.
//
//nolint:revive // removing names loses context.
func (*stateAccessor) OpenStorageTrie(stateRoot common.Hash, addr common.Address, accountRoot common.Hash, self state.Trie) (state.Trie, error) {
	accountTrie, ok := self.(*accountTrie)
	if !ok {
		return nil, fmt.Errorf("invalid account trie type: %T", self)
	}
	return newStorageTrie(accountTrie), nil
}

// CopyTrie returns a deep copy of the given trie.
func (*stateAccessor) CopyTrie(t state.Trie) state.Trie {
	switch t := t.(type) {
	case *accountTrie:
		return t.Copy()
	case *storageTrie:
		return nil // wraps the account trie; must be re-opened separately
	default:
		panic(fmt.Errorf("unknown trie type %T", t))
	}
}
