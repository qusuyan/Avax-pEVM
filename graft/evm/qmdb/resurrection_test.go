// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package qmdb

import (
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"github.com/stretchr/testify/require"
)

// TestDestructNotifierContract pins that accountTrie satisfies the QMDB-only
// capability interface libevm's IntermediateRoot uses to report
// destruct-then-resurrect (patch P12). The method is deliberately not
// DeleteAccount: every state.Trie declares that, so gating on it would fire
// the hook for the MPT and Firewood backends too.
func TestDestructNotifierContract(t *testing.T) {
	db, _ := newTestDB(t)
	tr, err := newAccountTrie(types.EmptyRootHash, db)
	require.NoError(t, err)

	var notifier interface {
		NotifyResurrection(common.Address) error
	} = tr
	require.NotNil(t, notifier)
}

// TestResurrectionViaNotifierClearsStorage simulates exactly what the libevm
// hook does — NotifyResurrection before the resurrected account's writes
// are staged — and asserts the old storage is unreachable afterwards.
func TestResurrectionViaNotifierClearsStorage(t *testing.T) {
	db, _ := newTestDB(t)

	slot := []byte("slot")
	ethRoot0 := blockHash(0xD1)
	commitBlock(t, db, types.EmptyRootHash, ethRoot0, common.Hash{}, blockHash(1), 0, func(tr *accountTrie) {
		require.NoError(t, tr.UpdateAccount(addr(3), account(1)))
		require.NoError(t, tr.UpdateStorage(addr(3), slot, []byte("pre")))
	})

	// Block 1: the account is destroyed and re-created in the same block.
	// libevm never reports that case to the trie on its own; P12's hook
	// does, BEFORE the resurrected writes are staged.
	ethRoot1 := blockHash(0xD2)
	commitBlock(t, db, ethRoot0, ethRoot1, blockHash(1), blockHash(2), 1, func(tr *accountTrie) {
		require.NoError(t, tr.NotifyResurrection(addr(3))) // the libevm hook
		require.NoError(t, tr.UpdateAccount(addr(3), account(2)))
		require.NoError(t, tr.UpdateStorage(addr(3), []byte("other"), []byte("new")))
	})

	after, err := newAccountTrie(ethRoot1, db)
	require.NoError(t, err)

	acct, err := after.GetAccount(addr(3))
	require.NoError(t, err)
	require.NotNil(t, acct)
	require.Equal(t, uint64(2), acct.Nonce)

	got, err := after.GetStorage(addr(3), slot)
	require.NoError(t, err)
	require.Nil(t, got, "resurrected account must not inherit pre-destruct storage")

	got, err = after.GetStorage(addr(3), []byte("other"))
	require.NoError(t, err)
	require.Equal(t, []byte("new"), got)
}
