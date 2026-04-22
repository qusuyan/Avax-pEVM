package parallel

import (
	"fmt"

	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/params"
)

// WorkerGasMeter advances a worker EVM's cumulative top-level gas during
// validation and commit phases. Backed by executorCore in production.
type WorkerGasMeter interface {
	AddTopLevelGas(workerID int, delta uint64) error
}

// WorkerGasBindable is an optional extension implemented by BlockState
// implementations that want to receive a WorkerGasMeter after worker EVMs are
// initialized. The binding happens via type assertion so the base BlockState
// interface does not need to grow.
type WorkerGasBindable interface {
	BindWorkerGasMeter(meter WorkerGasMeter)
}

// StateAccessGasPricer returns the scheduler-accounting gas cost for each
// category of state access performed during validation and commit.
type StateAccessGasPricer interface {
	ValidationReadCost(key AccountFieldKey) uint64
	CommitLifecycleCost(lifecycle AccountLifecycle) uint64
	CommitWriteCost(key AccountFieldKey) uint64
	CommitLogCost(topicCount int) uint64
	CommitPreimageCost(size int) uint64
}

// defaultStateAccessGasPricer implements StateAccessGasPricer by drawing costs
// from the VM's fork-aware instruction set via LookupSchedulerAccountingCost.
type defaultStateAccessGasPricer struct {
	sloadCost       uint64
	sstoreCost      uint64
	createCost      uint64
	selfdestructCost uint64
	logCosts        [5]uint64 // LOG0..LOG4
}

// NewDefaultStateAccessGasPricer constructs a pricer that draws its constants
// from the instruction set that corresponds to the supplied chain rules.
func NewDefaultStateAccessGasPricer(rules params.Rules) (StateAccessGasPricer, error) {
	lookup := func(op vm.OpCode) (uint64, error) {
		cost, err := vm.LookupSchedulerAccountingCost(rules, op)
		if err != nil {
			return 0, fmt.Errorf("scheduler accounting cost for %v: %w", op, err)
		}
		return cost, nil
	}

	sload, err := lookup(vm.SLOAD)
	if err != nil {
		return nil, err
	}
	sstore, err := lookup(vm.SSTORE)
	if err != nil {
		return nil, err
	}
	create, err := lookup(vm.CREATE)
	if err != nil {
		return nil, err
	}
	selfdestruct, err := lookup(vm.SELFDESTRUCT)
	if err != nil {
		return nil, err
	}

	var logCosts [5]uint64
	for n := 0; n <= 4; n++ {
		op := vm.OpCode(int(vm.LOG0) + n)
		c, err := lookup(op)
		if err != nil {
			return nil, err
		}
		logCosts[n] = c
	}

	return &defaultStateAccessGasPricer{
		sloadCost:        sload,
		sstoreCost:       sstore,
		createCost:       create,
		selfdestructCost: selfdestruct,
		logCosts:         logCosts,
	}, nil
}

func (p *defaultStateAccessGasPricer) ValidationReadCost(key AccountFieldKey) uint64 {
	if key.Kind == StateObjectStorage {
		return p.sloadCost
	}
	return 0
}

func (p *defaultStateAccessGasPricer) CommitLifecycleCost(lifecycle AccountLifecycle) uint64 {
	switch lifecycle {
	case lifecycleCreated:
		return p.createCost
	case lifecycleDestructed:
		return p.selfdestructCost
	case lifecycleCreatedAndDestructed:
		return p.createCost + p.selfdestructCost
	default:
		return 0
	}
}

func (p *defaultStateAccessGasPricer) CommitWriteCost(key AccountFieldKey) uint64 {
	if key.Kind == StateObjectStorage {
		return p.sstoreCost
	}
	return 0
}

func (p *defaultStateAccessGasPricer) CommitLogCost(topicCount int) uint64 {
	if topicCount < 0 || topicCount > 4 {
		topicCount = 4
	}
	return p.logCosts[topicCount]
}

func (p *defaultStateAccessGasPricer) CommitPreimageCost(size int) uint64 {
	return vm.SchedulerKeccak256MemoryCost(size)
}

// stateAccessGasMeter combines a WorkerGasMeter and StateAccessGasPricer into
// a single helper shared by MVCC and LWW block state implementations.
// All charge methods are nil-safe: if either meter or pricer is nil the call is
// a no-op. Zero-delta charges are also skipped.
type stateAccessGasMeter struct {
	meter  WorkerGasMeter
	pricer StateAccessGasPricer
}

func (m *stateAccessGasMeter) charge(workerID int, cost uint64) {
	if m == nil || m.meter == nil || cost == 0 {
		return
	}
	// Errors from AddTopLevelGas are best-effort: they indicate an invalid
	// workerID (which shouldn't happen in normal operation) and there is no
	// appropriate way to propagate them from inside hot validation/commit loops.
	_ = m.meter.AddTopLevelGas(workerID, cost)
}

func (m *stateAccessGasMeter) chargeValidationRead(workerID int, key AccountFieldKey) {
	if m == nil || m.pricer == nil {
		return
	}
	m.charge(workerID, m.pricer.ValidationReadCost(key))
}

func (m *stateAccessGasMeter) chargeCommitLifecycle(workerID int, lifecycle AccountLifecycle) {
	if m == nil || m.pricer == nil {
		return
	}
	m.charge(workerID, m.pricer.CommitLifecycleCost(lifecycle))
}

func (m *stateAccessGasMeter) chargeCommitWrite(workerID int, key AccountFieldKey) {
	if m == nil || m.pricer == nil {
		return
	}
	m.charge(workerID, m.pricer.CommitWriteCost(key))
}

func (m *stateAccessGasMeter) chargeCommitLog(workerID int, log *types.Log) {
	if m == nil || m.pricer == nil || log == nil {
		return
	}
	m.charge(workerID, m.pricer.CommitLogCost(len(log.Topics)))
}

func (m *stateAccessGasMeter) chargeCommitPreimage(workerID int, preimage []byte) {
	if m == nil || m.pricer == nil {
		return
	}
	m.charge(workerID, m.pricer.CommitPreimageCost(len(preimage)))
}
