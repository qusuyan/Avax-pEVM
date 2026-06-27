package parallel

import (
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/triedb"
)

// TestSequentialBlockStateCreateDestructDeletesPerTx verifies that the repack
// builder's block state (SequentialBlockState) realises an EIP-6780 create+
// self-destruct (lifecycleCreatedAndDestructed) as a deletion at the tx
// boundary, so a later tx in the same block reads the contract as empty. Before
// the per-tx Finalise was added, the self-destructed object stayed live until
// block end and remained readable, baking a wrong gas/state into the sealed
// (repacked) block. This mirrors the canonical serial path
// (core.applyTransaction -> statedb.Finalise(true)).
func TestSequentialBlockStateCreateDestructDeletesPerTx(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	statedb, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("new state: %v", err)
	}
	sbs := NewSequentialBlockState(statedb)

	contract := common.HexToAddress("0x00000000000000000000000000000000c0FFee00")
	code := []byte{0x60, 0x00, 0x60, 0x00, 0xf3}

	// tx0: create the contract, give it code, and self-destruct it in the same tx.
	tx0 := NewBaseTxnState(sbs, common.HexToHash("0x01"), 0, 0, ERROR_VERSION)
	tx0.CreateAccount(contract)
	tx0.SetNonce(contract, 1)
	tx0.SetCode(contract, code)
	tx0.Selfdestruct6780(contract)
	if err := tx0.CommitTxn(ERROR_VERSION, 0); err != nil {
		t.Fatalf("commit tx0: %v", err)
	}

	// tx1: a later tx must observe the contract as gone.
	tx1 := NewBaseTxnState(sbs, common.HexToHash("0x02"), 1, 0, ERROR_VERSION)
	if size := tx1.GetCodeSize(contract); size != 0 {
		t.Fatalf("created+self-destructed contract still has code (size=%d); destruct not realised at tx boundary", size)
	}
	if tx1.Exist(contract) {
		t.Fatalf("created+self-destructed contract still exists for a later tx")
	}
}
