package parallel

import ethparams "github.com/ava-labs/libevm/params"

// Of a transaction's intrinsic gas, the executors whose worker EVMs split gas
// cost (see vm.EVM.SplitGasCost) put only its clock gas on a worker's gas
// clock: what pays for work done while the transaction executes. Most of the
// intrinsic gas pays for work done elsewhere: gossiping and storing the
// transaction and its data, and verifying its predicates before the block
// executes. The rest is deferred, as the rest of an SSTORE's price is.
//
// Calibration, from per-transaction latencies measured while replaying
// mainnet blocks: outside of its instructions a transaction takes about 20µs
// to execute (setting up its state transition, debiting and crediting
// accounts), one that runs code a few µs more, and the time grows by under
// 1ns per gas of intrinsic gas above params.TxGas. The clock under deferred
// gas accounting runs at about 4.5ns per gas.
const (
	// IntrinsicBaseClockGas is the clock gas of every transaction's
	// intrinsic gas. An executor charges it on the worker's clock as the
	// transaction's execution starts, before the EVM runs the transaction,
	// and the state transition charges the rest of the clock gas once it
	// knows the transaction's intrinsic gas.
	IntrinsicBaseClockGas uint64 = 4_500
	// IntrinsicCodeClockGas is what the clock gas of a transaction that runs
	// code, at the address it calls or as the init code of a contract it
	// creates, adds to IntrinsicBaseClockGas. A call to a precompile runs no
	// code.
	IntrinsicCodeClockGas uint64 = 1_000
	// intrinsicDataClockPercent is the percentage of the rest of the
	// intrinsic gas above params.TxGas, which pays for data and for creating
	// a contract, that is clock gas.
	intrinsicDataClockPercent = 15
)

// IntrinsicClockGas returns the clock gas of a transaction's intrinsic gas,
// intrinsicGas, of which accessListGas pays for the accounts and storage slots
// of its access list (EIP-2930) and predicateGas for verifying its predicates.
// It is IntrinsicBaseClockGas, plus IntrinsicCodeClockGas if the transaction
// runs code, plus accessListGas, which pays for reads of state that happen
// while the transaction executes, plus intrinsicDataClockPercent percent of
// the rest above params.TxGas that does not pay for predicates. It is never
// more than intrinsicGas.
func IntrinsicClockGas(intrinsicGas, accessListGas, predicateGas uint64, runsCode bool) uint64 {
	clock := IntrinsicBaseClockGas
	if runsCode {
		clock += IntrinsicCodeClockGas
	}
	var rest uint64
	if fixed := ethparams.TxGas + accessListGas + predicateGas; intrinsicGas > fixed {
		rest = intrinsicGas - fixed
	}
	// Cannot overflow: a transaction's gas limit bounds its intrinsic gas.
	clock += accessListGas + rest*intrinsicDataClockPercent/100
	return min(clock, intrinsicGas)
}
