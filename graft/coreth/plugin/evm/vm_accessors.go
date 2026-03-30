package evm

import "github.com/ava-labs/avalanchego/graft/coreth/core"

// BlockChain exposes the initialized blockchain for offline tooling that needs
// to execute transactions against the current VM state.
func (vm *VM) BlockChain() *core.BlockChain {
	return vm.blockChain
}
