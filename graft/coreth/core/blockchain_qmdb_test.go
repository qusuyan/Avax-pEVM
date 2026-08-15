// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package core

import (
	"testing"

	"github.com/ava-labs/avalanchego/graft/evm/firewood"
	"github.com/ava-labs/avalanchego/vms/evm/sync/customrawdb"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/trie"
	"github.com/ava-labs/libevm/triedb"
	"github.com/stretchr/testify/require"
)

// TestQMDBSchemeInstallsBackendOverride pins that a qmdb-schemed CacheConfig
// installs a triedb DBOverride: the scheme must fail loudly inside the
// backend constructor rather than silently falling through to hashdb (a nil
// DBOverride would select the hashdb default).
func TestQMDBSchemeInstallsBackendOverride(t *testing.T) {
	cfg := *DefaultCacheConfigWithScheme(customrawdb.QMDBScheme)
	cfg.ChainDataDir = t.TempDir()
	trieConfig := cfg.triedbConfig()
	require.NotNil(t, trieConfig.DBOverride)
}

// TestOnlyQMDBImplementsResurrectionNotifier pins the P12 capability gate
// from the negative side: libevm's IntermediateRoot fires the resurrection
// hook only for tries implementing NotifyResurrection, so no other backend
// may satisfy it. (An earlier revision gated on DeleteAccount, which every
// state.Trie declares — that silently changed hash-scheme and Firewood
// write streams.) A future change adding the method to another adapter would
// fail here rather than corrupting roots in production.
func TestOnlyQMDBImplementsResurrectionNotifier(t *testing.T) {
	type resurrectionNotifier interface {
		NotifyResurrection(common.Address) error
	}

	// The stock MPT trie must NOT satisfy the interface.
	memDB := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(memDB, triedb.HashDefaults)
	defer tdb.Close()
	stateTrie, err := trie.NewStateTrie(trie.StateTrieID(types.EmptyRootHash), tdb)
	require.NoError(t, err)
	_, ok := any(stateTrie).(resurrectionNotifier)
	require.False(t, ok, "the MPT trie must not satisfy the QMDB-only resurrection hook")

	// The Firewood adapter's trie must NOT satisfy it either: its
	// DeleteAccount issues a prefix delete, so firing the hook would change
	// its committed write stream.
	fwDB, err := firewood.New(firewood.DefaultConfig(t.TempDir()))
	require.NoError(t, err)
	defer fwDB.Close()
	fwState := firewood.NewStateAccessor(nil, fwDB)
	fwTrie, err := fwState.OpenTrie(types.EmptyRootHash)
	require.NoError(t, err)
	_, ok = any(fwTrie).(resurrectionNotifier)
	require.False(t, ok, "the Firewood trie must not satisfy the QMDB-only resurrection hook")
}
