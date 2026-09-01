package parallel

import "fmt"

// NewDeterministicBlockSTMRuntime builds a Runtime backed by
// StateDBDeterministicBlockSTMBlockState (doc/done/deterministic_block_stm_design.md).
//
// This method deliberately lives in its own file and is NOT part of the
// RuntimeBuilder interface: widening the interface would break existing
// implementers (test builders in particular). The deterministic-block-stm
// executor factory reaches it through an extension-interface type assertion.
//
// Both NewParallelBaseTxnState and NewParallelDeltaTxnState are valid
// TxnStateFactory choices: like the original BlockSTM store, the
// deterministic store folds Set/Delta balance entries at read time and
// validates them with both version and value comparison.
func (b DefaultRuntimeBuilder) NewDeterministicBlockSTMRuntime() (*Runtime, error) {
	if len(b.Txs) > DetBlockSTMMaxTxCount {
		// Checked here so oversized blocks surface as a graceful factory
		// error; the block-state constructor's panic is the last-resort
		// wiring assert.
		return nil, fmt.Errorf("tx count %d exceeds deterministic-block-stm packing limit %d", len(b.Txs), DetBlockSTMMaxTxCount)
	}
	blockState := NewStateDBDeterministicBlockSTMBlockState(b.StateDB, b.txHashes(), b.normalizeWorkerCount())
	return b.newRuntime(blockState)
}
