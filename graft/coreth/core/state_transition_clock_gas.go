package core

import (
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/libevm/core/types"
	ethparams "github.com/ava-labs/libevm/params"
)

// consumeSplitIntrinsicGas accounts for gas, the message's intrinsic gas, on
// the scheduler clock of an EVM that splits gas cost (see vm.EVM.SplitGasCost):
// its clock gas (parallel.IntrinsicClockGas) advances the clock, and the rest
// is deferred. The executor running the message has already charged
// parallel.IntrinsicBaseClockGas of the clock gas.
func (st *StateTransition) consumeSplitIntrinsicGas(gas uint64, rules params.Rules, contractCreation bool) error {
	var accessList, predicates uint64
	if st.msg.AccessList != nil {
		// IntrinsicGas has computed this already, without error.
		total, err := accessListGas(rules, st.msg.AccessList)
		if err != nil {
			return err
		}
		accessList = accessListWarmingGas(rules, st.msg.AccessList)
		predicates = total - accessList
	}
	clock := parallel.IntrinsicClockGas(gas, accessList, predicates, st.runsCode(contractCreation))
	st.intrinsicClockGas = clock
	// Neither subtraction wraps: gas is at least params.TxGas, and so is clock
	// at least parallel.IntrinsicBaseClockGas.
	st.evm.ConsumeSplitTopLevelGas(gas-parallel.IntrinsicBaseClockGas, clock-parallel.IntrinsicBaseClockGas)
	return nil
}

// accessListWarmingGas returns the intrinsic gas of the tuples of accessList
// that are not predicates: what they pay for the accounts and storage slots
// they list (EIP-2930). It does not overflow where accessListGas does not.
func accessListWarmingGas(rules params.Rules, accessList types.AccessList) uint64 {
	predicaters := params.GetRulesExtra(rules).Predicaters
	var gas uint64
	for _, accessTuple := range accessList {
		if _, ok := predicaters[accessTuple.Address]; ok {
			continue
		}
		gas += ethparams.TxAccessListAddressGas + uint64(len(accessTuple.StorageKeys))*ethparams.TxAccessListStorageKeyGas
	}
	return gas
}

// runsCode reports whether applying the message runs code in the EVM: the init
// code of the contract that it creates, or the code at the address that it
// calls. A call to a precompile runs none. For a call it reads only what the
// call reads itself: whether the address exists and, if so, its code.
func (st *StateTransition) runsCode(contractCreation bool) bool {
	if contractCreation {
		return len(st.msg.Data) > 0
	}
	to := st.to()
	return !st.evm.IsPrecompile(to) && st.state.Exist(to) && st.state.GetCodeSize(to) > 0
}
