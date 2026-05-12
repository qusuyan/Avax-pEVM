// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package main

import (
	"encoding/json"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/stretchr/testify/require"
)

func TestResolvePredefinedConfigSkipCoinbase(t *testing.T) {
	require := require.New(t)
	core.SkipCoinbase = false
	t.Cleanup(func() {
		core.SkipCoinbase = false
	})

	configBytes, err := resolvePredefinedConfig(
		"firewood+parallel-sequential-validate-skip-coinbase",
		map[string]any{"parallel-execution-workers": 4},
	)
	require.NoError(err)
	require.True(core.SkipCoinbase)

	var config map[string]any
	require.NoError(json.Unmarshal(configBytes, &config))
	require.Equal("firewood", config["state-scheme"])
	require.Equal("sequential-validate", config["parallel-execution-type"])
	require.Equal(baseTxnStateType, config[parallelTxnStateTypeKey])
	require.Equal(float64(4), config["parallel-execution-workers"])
}

func TestResolvePredefinedConfigBlockSTM(t *testing.T) {
	require := require.New(t)
	core.SkipCoinbase = false
	t.Cleanup(func() {
		core.SkipCoinbase = false
	})

	configBytes, err := resolvePredefinedConfig(
		"firewood+parallel-block-stm-base",
		map[string]any{"parallel-execution-workers": 4},
	)
	require.NoError(err)
	require.False(core.SkipCoinbase)

	var config map[string]any
	require.NoError(json.Unmarshal(configBytes, &config))
	require.Equal("firewood", config["state-scheme"])
	require.Equal("block-stm", config["parallel-execution-type"])
	require.Equal(baseTxnStateType, config[parallelTxnStateTypeKey])
	require.Equal(float64(4), config["parallel-execution-workers"])
}

func TestResolvePredefinedConfigDeterministicMVCC(t *testing.T) {
	require := require.New(t)
	core.SkipCoinbase = false
	t.Cleanup(func() {
		core.SkipCoinbase = false
	})

	configBytes, err := resolvePredefinedConfig(
		"firewood+parallel-deterministic-mvcc-delta",
		map[string]any{"parallel-execution-workers": 4},
	)
	require.NoError(err)
	require.False(core.SkipCoinbase)

	var config map[string]any
	require.NoError(json.Unmarshal(configBytes, &config))
	require.Equal("firewood", config["state-scheme"])
	require.Equal("deterministic-mvcc", config["parallel-execution-type"])
	require.Equal("delta", config[parallelTxnStateTypeKey])
	require.Equal(float64(4), config["parallel-execution-workers"])
}

func TestResolvePredefinedConfigBlockSTMDelta(t *testing.T) {
	require := require.New(t)
	core.SkipCoinbase = false
	t.Cleanup(func() {
		core.SkipCoinbase = false
	})

	configBytes, err := resolvePredefinedConfig(
		"firewood+parallel-block-stm-delta",
		map[string]any{"parallel-execution-workers": 4},
	)
	require.NoError(err)
	require.False(core.SkipCoinbase)

	var config map[string]any
	require.NoError(json.Unmarshal(configBytes, &config))
	require.Equal("firewood", config["state-scheme"])
	require.Equal("block-stm", config["parallel-execution-type"])
	require.Equal("delta", config[parallelTxnStateTypeKey])
	require.Equal(float64(4), config["parallel-execution-workers"])
}
