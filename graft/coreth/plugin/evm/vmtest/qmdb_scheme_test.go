// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package vmtest

import (
	"encoding/json"
	"testing"

	"github.com/ava-labs/avalanchego/vms/evm/sync/customrawdb"
	"github.com/stretchr/testify/require"
)

// TestOverrideSchemeConfigQMDB pins P13: a "qmdb" run must actually get the
// scheme (and its required companion flags) injected, or the VM would
// silently initialize the default hash scheme and the test would pass
// vacuously.
func TestOverrideSchemeConfigQMDB(t *testing.T) {
	out, err := OverrideSchemeConfig(customrawdb.QMDBScheme, `{"log-level":"info"}`)
	require.NoError(t, err)

	var cfg map[string]interface{}
	require.NoError(t, json.Unmarshal([]byte(out), &cfg))

	require.Equal(t, customrawdb.QMDBScheme, cfg["state-scheme"])
	require.Equal(t, float64(0), cfg["snapshot-cache"])
	require.Equal(t, false, cfg["state-sync-enabled"])
	require.Equal(t, true, cfg["pruning-enabled"])
	require.Equal(t, "info", cfg["log-level"], "existing keys must be preserved")
}

// TestOverrideSchemeConfigFirewoodUnchanged guards the shared code path.
func TestOverrideSchemeConfigFirewoodUnchanged(t *testing.T) {
	out, err := OverrideSchemeConfig(customrawdb.FirewoodScheme, `{}`)
	require.NoError(t, err)

	var cfg map[string]interface{}
	require.NoError(t, json.Unmarshal([]byte(out), &cfg))
	require.Equal(t, customrawdb.FirewoodScheme, cfg["state-scheme"])
	require.NotContains(t, cfg, "pruning-enabled", "firewood keeps archive support")
}
