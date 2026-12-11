// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package core

import (
	"github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/avalanchego/graft/coreth/params/extras"
	"github.com/ava-labs/avalanchego/vms/evm/predicate"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
)

// applyMessageWithOpLatency is [ApplyMessage] while per-instruction latency
// profiling is enabled. It also records the time the message spends outside
// the interpreter loop against the intrinsic gas it was charged, less any for
// verifying its predicates; see [vm.OpLatencyTx]. On an EVM that splits gas
// cost, it records it against the clock gas of the intrinsic gas instead,
// which leaves out predicate gas too, as it does the rest that is deferred.
func applyMessageWithOpLatency(evm *vm.EVM, msg *Message, gp *GasPool) (*ExecutionResult, error) {
	// Everything from here on is cut out of the task of a parallel executor
	// that applies the message, if any.
	tx := evm.BeginOpLatencyTx()
	// Computed before the message's sample starts, so as not to add to its
	// time.
	var predicateGas uint64
	if len(msg.AccessList) > 0 {
		rules := evm.ChainConfig().Rules(evm.Context.BlockNumber, params.IsMergeTODO, evm.Context.Time)
		predicateGas = opLatencyPredicateGas(params.GetRulesExtra(rules), msg.AccessList)
	}
	tx.Start()
	st := NewStateTransition(evm, msg, gp)
	res, err := st.TransitionDb()
	// A message that fails a consensus check is not applied and is not
	// recorded, nor are any instructions it ran before its execution was
	// invalidated: its tally is dropped.
	if err != nil {
		tx.Discard()
		return res, err
	}
	untimedGas := predicateGas
	if evm.SplitsGasCost() {
		untimedGas = st.intrinsicGas - st.intrinsicClockGas
	}
	tx.End(st.intrinsicGas, untimedGas)
	return res, err
}

// opLatencyPredicateGas returns the part of the intrinsic gas of a message with
// accessList that pays for verifying its predicates, as accessListGas charges
// it. Predicates are verified with the block, outside [ApplyMessage]; only
// parsing them, to price them, and adding them to the access list happen
// within it.
func opLatencyPredicateGas(rules *extras.Rules, accessList types.AccessList) uint64 {
	if !rules.PredicatersExist() {
		return 0
	}
	var gas uint64
	for _, tuple := range accessList {
		predicater, ok := rules.Predicaters[tuple.Address]
		if !ok {
			continue
		}
		// An error makes the intrinsic gas fail too, and the message with it.
		g, err := predicater.PredicateGas(predicate.Predicate(tuple.StorageKeys), rules)
		if err == nil {
			gas += g
		}
	}
	return gas
}
