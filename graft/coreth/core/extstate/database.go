// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package extstate

import (
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/ethdb"
	"github.com/ava-labs/libevm/triedb"

	"github.com/ava-labs/avalanchego/graft/evm/firewood"
	"github.com/ava-labs/avalanchego/graft/evm/qmdb"
)

func NewDatabaseWithConfig(db ethdb.Database, config *triedb.Config) state.Database {
	coredb := state.NewDatabaseWithConfig(db, config)
	return wrapForBackend(coredb)
}

func NewDatabaseWithNodeDB(db ethdb.Database, triedb *triedb.Database) state.Database {
	coredb := state.NewDatabaseWithNodeDB(db, triedb)
	return wrapForBackend(coredb)
}

// wrapForBackend routes trie operations to a custom backend's accessor when
// one is installed.
func wrapForBackend(db state.Database) state.Database {
	switch backend := db.TrieDB().Backend().(type) {
	case *firewood.TrieDB:
		return firewood.NewStateAccessor(db, backend)
	case *qmdb.TrieDB:
		return qmdb.NewStateAccessor(db, backend)
	default:
		return db
	}
}
