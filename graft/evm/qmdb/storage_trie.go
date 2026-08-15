// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package qmdb

import (
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/trie/trienode"
)

var _ state.Trie = (*storageTrie)(nil)

// storageTrie wraps the account trie: QMDB uses one flat keyspace, so all
// storage changes are managed by the account trie.
type storageTrie struct {
	*accountTrie
}

func newStorageTrie(accountTrie *accountTrie) *storageTrie {
	return &storageTrie{accountTrie: accountTrie}
}

// Commit is a no-op: all changes are managed by the account trie.
func (*storageTrie) Commit(bool) (common.Hash, *trienode.NodeSet, error) {
	return common.Hash{}, nil, nil
}

// Hash returns the zero hash: storage roots are internal to QMDB.
func (*storageTrie) Hash() common.Hash {
	return common.Hash{}
}

// Copy returns nil: copied storage tries must be re-opened.
func (*storageTrie) Copy() *storageTrie {
	return nil
}
