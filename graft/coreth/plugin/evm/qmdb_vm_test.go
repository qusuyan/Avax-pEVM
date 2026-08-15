// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package evm

import (
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/vmtest"
	"github.com/ava-labs/avalanchego/upgrade/upgradetest"
	"github.com/ava-labs/avalanchego/vms/evm/sync/customrawdb"
	"github.com/stretchr/testify/require"
)

// TestQMDBVMInitialize is Step D's smoke test: it drives a full VM
// Initialize under the qmdb scheme, which exercises P9's config guards, the
// eth backend's scheme parsing, the triedb backend installation, and the
// genesis commit through QMDB. Deliberately a dedicated test rather than an
// entry in vmtest.Schemes, which would fan out to flows QMDB does not
// support (state sync, proofs, snapshots).
func TestQMDBVMInitialize(t *testing.T) {
	fork := upgradetest.Latest
	vm := newDefaultTestVM()
	vmtest.SetupTestVM(t, vm, vmtest.TestVMConfig{
		Fork:   &fork,
		Scheme: customrawdb.QMDBScheme,
	})

	// The chain must be live and reporting the qmdb scheme.
	require.Equal(t, customrawdb.QMDBScheme, vm.eth.BlockChain().CacheConfig().StateScheme)

	// Genesis state must be readable through the backend's translation.
	head := vm.eth.BlockChain().CurrentBlock()
	require.NotNil(t, head)
	require.True(t, vm.eth.BlockChain().HasState(head.Root),
		"genesis state must be reachable at the header root")
}
