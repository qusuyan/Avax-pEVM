// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package core

import (
	"math/big"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/avalanchego/vms/evm/sync/customrawdb"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/triedb"
	"github.com/stretchr/testify/require"
)

// TestQMDBGenesisHashMatchesHashScheme pins patch P5: committing genesis
// through the QMDB backend must leave the canonical MPT root in the header,
// so the genesis BLOCK HASH is identical to the hash-scheme one. Without it
// the opaque QMDB root would enter the header, breaking mainnet block 1's
// ParentHash and every restart identity check.
func TestQMDBGenesisHashMatchesHashScheme(t *testing.T) {
	config := params.Copy(params.TestChainConfig)
	genesis := &Genesis{
		Config: &config,
		Alloc: types.GenesisAlloc{
			common.Address{1}: {Balance: big.NewInt(1_000_000)},
			common.Address{2}: {Balance: big.NewInt(2), Nonce: 7},
			// Contract code and storage exercise the parts of the genesis
			// state construction mptStateRoot could silently diverge on.
			common.Address{3}: {
				Balance: big.NewInt(3),
				Code:    []byte{0x60, 0x01, 0x60, 0x02, 0x01},
				Storage: map[common.Hash]common.Hash{
					{0x01}: {0xaa},
					{0x02}: {0xbb},
				},
			},
		},
		GasLimit: 8_000_000,
	}

	hashDB := rawdb.NewMemoryDatabase()
	hashTrieDB := triedb.NewDatabase(hashDB, newDbConfig(t, rawdb.HashScheme))
	defer hashTrieDB.Close()
	hashBlock := genesis.MustCommit(hashDB, hashTrieDB)

	qmdbDB := rawdb.NewMemoryDatabase()
	qmdbTrieDB := triedb.NewDatabase(qmdbDB, newDbConfig(t, customrawdb.QMDBScheme))
	defer qmdbTrieDB.Close()
	qmdbBlock := genesis.MustCommit(qmdbDB, qmdbTrieDB)

	require.Equal(t, hashBlock.Root(), qmdbBlock.Root(), "genesis header root must stay the MPT root")
	require.Equal(t, hashBlock.Hash(), qmdbBlock.Hash(), "genesis block hash must be scheme-independent")
}
