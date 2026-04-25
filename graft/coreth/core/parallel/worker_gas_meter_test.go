package parallel

import (
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/params"
)

// mockWorkerGasMeter records charges per worker for test assertions.
type mockWorkerGasMeter struct {
	charges map[int]uint64
}

func newMockWorkerGasMeter() *mockWorkerGasMeter {
	return &mockWorkerGasMeter{charges: make(map[int]uint64)}
}

func (m *mockWorkerGasMeter) AddTopLevelGas(workerID int, delta uint64) error {
	m.charges[workerID] += delta
	return nil
}

func berlinRulesForTest() params.Rules {
	return params.Rules{
		IsHomestead: true, IsEIP150: true, IsEIP158: true,
		IsByzantium: true, IsConstantinople: true, IsIstanbul: true,
		IsBerlin: true,
	}
}

var testSlot = StorageKey(common.HexToHash("0xdeadbeef"))

func TestDefaultStateAccessGasPricerValidationRead(t *testing.T) {
	pricer, err := NewDefaultStateAccessGasPricer(berlinRulesForTest())
	if err != nil {
		t.Fatalf("NewDefaultStateAccessGasPricer: %v", err)
	}
	// Storage slots: Berlin SLOAD warm cost = WarmStorageReadCostEIP2929 = 100.
	if got := pricer.ValidationReadCost(testSlot); got != params.WarmStorageReadCostEIP2929 {
		t.Errorf("ValidationReadCost(storage) = %d, want %d", got, params.WarmStorageReadCostEIP2929)
	}
	// Account metadata reads (balance, nonce, code-hash, code) are charged the warm
	// BALANCE access cost as a proxy for in-memory validation work.
	wantMeta := params.WarmStorageReadCostEIP2929
	for _, key := range []AccountFieldKey{BalanceKey(), NonceKey(), CodeHashKey(), CodeKey()} {
		if got := pricer.ValidationReadCost(key); got != wantMeta {
			t.Errorf("ValidationReadCost(%v) = %d, want %d", key, got, wantMeta)
		}
	}
	// Extra and other unrecognised fields have zero validation read cost.
	if got := pricer.ValidationReadCost(ExtraKey()); got != 0 {
		t.Errorf("ValidationReadCost(extra) = %d, want 0", got)
	}
}

func TestDefaultStateAccessGasPricerCommitLifecycle(t *testing.T) {
	pricer, err := NewDefaultStateAccessGasPricer(berlinRulesForTest())
	if err != nil {
		t.Fatalf("NewDefaultStateAccessGasPricer: %v", err)
	}
	tests := []struct {
		lifecycle   AccountLifecycle
		wantNonZero bool
	}{
		{lifecycleCreated, true},
		{lifecycleDestructed, true},
		{lifecycleCreatedAndDestructed, true},
		{lifecycleUndoAbsent, false},
	}
	for _, tt := range tests {
		cost := pricer.CommitLifecycleCost(tt.lifecycle)
		if tt.wantNonZero && cost == 0 {
			t.Errorf("CommitLifecycleCost(%v) = 0, want non-zero", tt.lifecycle)
		}
		if !tt.wantNonZero && cost != 0 {
			t.Errorf("CommitLifecycleCost(%v) = %d, want 0", tt.lifecycle, cost)
		}
	}
}

func TestDefaultStateAccessGasPricerCommitLifecycleBothEqualsSum(t *testing.T) {
	pricer, err := NewDefaultStateAccessGasPricer(berlinRulesForTest())
	if err != nil {
		t.Fatalf("NewDefaultStateAccessGasPricer: %v", err)
	}
	createCost := pricer.CommitLifecycleCost(lifecycleCreated)
	destructCost := pricer.CommitLifecycleCost(lifecycleDestructed)
	bothCost := pricer.CommitLifecycleCost(lifecycleCreatedAndDestructed)
	if bothCost != createCost+destructCost {
		t.Errorf("createdAndDestructed cost %d != create %d + destruct %d", bothCost, createCost, destructCost)
	}
}

func TestDefaultStateAccessGasPricerCommitWrite(t *testing.T) {
	pricer, err := NewDefaultStateAccessGasPricer(berlinRulesForTest())
	if err != nil {
		t.Fatalf("NewDefaultStateAccessGasPricer: %v", err)
	}
	// Storage writes are charged.
	if got := pricer.CommitWriteCost(testSlot); got == 0 {
		t.Error("CommitWriteCost(storage) = 0, want non-zero")
	}
	// Non-storage writes are not charged.
	for _, key := range []AccountFieldKey{BalanceKey(), NonceKey(), CodeHashKey(), CodeKey(), ExtraKey()} {
		if got := pricer.CommitWriteCost(key); got != 0 {
			t.Errorf("CommitWriteCost(%v) = %d, want 0", key, got)
		}
	}
}

func TestDefaultStateAccessGasPricerCommitLog(t *testing.T) {
	pricer, err := NewDefaultStateAccessGasPricer(berlinRulesForTest())
	if err != nil {
		t.Fatalf("NewDefaultStateAccessGasPricer: %v", err)
	}
	// Each additional topic strictly increases the cost.
	prev := uint64(0)
	for n := 0; n <= 4; n++ {
		log := &types.Log{Topics: make([]common.Hash, n)}
		cost := pricer.CommitLogCost(len(log.Topics))
		if cost == 0 {
			t.Errorf("CommitLogCost(%d topics) = 0, want non-zero", n)
		}
		if cost <= prev {
			t.Errorf("CommitLogCost(%d topics) = %d <= CommitLogCost(%d topics) = %d, want strictly increasing", n, cost, n-1, prev)
		}
		prev = cost
	}
}

func TestDefaultStateAccessGasPricerCommitPreimage(t *testing.T) {
	pricer, err := NewDefaultStateAccessGasPricer(berlinRulesForTest())
	if err != nil {
		t.Fatalf("NewDefaultStateAccessGasPricer: %v", err)
	}
	// Zero-length preimage: no cost.
	if got := pricer.CommitPreimageCost(0); got != 0 {
		t.Errorf("CommitPreimageCost(0) = %d, want 0", got)
	}
	// 32-byte preimage: 1 word.
	cost32 := pricer.CommitPreimageCost(32)
	if cost32 == 0 {
		t.Error("CommitPreimageCost(32) = 0, want non-zero")
	}
	// 64-byte preimage: 2 words, exactly twice the 32-byte cost.
	if got := pricer.CommitPreimageCost(64); got != 2*cost32 {
		t.Errorf("CommitPreimageCost(64) = %d, want %d (2×32-byte cost)", got, 2*cost32)
	}
}

func TestStateAccessGasMeterNilReceiverNoOp(t *testing.T) {
	// A nil *stateAccessGasMeter must not panic.
	var m *stateAccessGasMeter
	m.chargeValidationRead(0, testSlot)
	m.chargeCommitLifecycle(0, lifecycleCreated)
	m.chargeCommitWrite(0, testSlot)
	m.chargeCommitLog(0, &types.Log{})
	m.chargeCommitPreimage(0, []byte{0x01})
}

func TestStateAccessGasMeterNilPricerNoOp(t *testing.T) {
	mock := newMockWorkerGasMeter()
	m := &stateAccessGasMeter{meter: mock, pricer: nil}
	// With nil pricer, no charges should be made.
	m.chargeValidationRead(0, testSlot)
	m.chargeCommitLifecycle(0, lifecycleCreated)
	m.chargeCommitWrite(0, testSlot)
	m.chargeCommitLog(0, &types.Log{})
	m.chargeCommitPreimage(0, []byte{0x01})
	if total := mock.charges[0]; total != 0 {
		t.Errorf("nil pricer: expected 0 charges, got %d", total)
	}
}

func TestStateAccessGasMeterNilMeterNoOp(t *testing.T) {
	pricer, _ := NewDefaultStateAccessGasPricer(berlinRulesForTest())
	m := &stateAccessGasMeter{meter: nil, pricer: pricer}
	// With nil meter, charge helpers must not panic.
	m.chargeValidationRead(0, testSlot)
	m.chargeCommitLifecycle(0, lifecycleCreated)
}

func TestStateAccessGasMeterChargesCorrectWorker(t *testing.T) {
	pricer, err := NewDefaultStateAccessGasPricer(berlinRulesForTest())
	if err != nil {
		t.Fatalf("NewDefaultStateAccessGasPricer: %v", err)
	}
	mock := newMockWorkerGasMeter()
	m := &stateAccessGasMeter{meter: mock, pricer: pricer}

	m.chargeValidationRead(0, testSlot)
	m.chargeValidationRead(1, testSlot)
	m.chargeValidationRead(1, testSlot)

	if mock.charges[0] == 0 {
		t.Error("worker 0 should have received charges")
	}
	if mock.charges[1] != 2*mock.charges[0] {
		t.Errorf("worker 1 (2 reads) should be charged twice worker 0 (1 read): w0=%d w1=%d", mock.charges[0], mock.charges[1])
	}
}

func TestStateAccessGasMeterDoesNotChargeCommitPath(t *testing.T) {
	pricer, err := NewDefaultStateAccessGasPricer(berlinRulesForTest())
	if err != nil {
		t.Fatalf("NewDefaultStateAccessGasPricer: %v", err)
	}
	mock := newMockWorkerGasMeter()
	m := &stateAccessGasMeter{meter: mock, pricer: pricer}

	m.chargeCommitLifecycle(0, lifecycleCreated)
	m.chargeCommitWrite(0, testSlot)
	m.chargeCommitLog(0, &types.Log{Topics: []common.Hash{{}}})
	m.chargeCommitPreimage(0, []byte{0x01})

	if total := mock.charges[0]; total != 0 {
		t.Fatalf("commit path charged worker gas: got %d want 0", total)
	}
}
