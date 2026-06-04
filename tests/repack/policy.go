package repack

import (
	"fmt"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
)

type PushResult struct {
	EmittedBlock      *PackedBlock
	EmittedSchedule   *blockexecutor.Schedule
	CandidateIncluded bool
}

// Policy incrementally assigns observed source transactions to emitted packed blocks.
//
// Policies that do not produce a deterministic-executor schedule return nil for
// the schedule slot in both PushResult and ForceEmitCurrent; downstream
// consumers treat a nil schedule as "use the executor's algorithmic scheduling".
type Policy interface {
	Name() string
	PushCandidate(candidate Candidate) (PushResult, error)
	ForceEmitCurrent() (*PackedBlock, *blockexecutor.Schedule, error)
	GasLimit() uint64
	NumWorkers() uint64
}

// NormalizeConstraints fills in default packing limits and validates required ones.
func NormalizeConstraints(c Constraints) (Constraints, error) {
	if c.GasLimit == 0 {
		return c, fmt.Errorf("block gas limit must be non-zero")
	}
	if c.Workers <= 0 {
		c.Workers = 1
	}
	if c.LookaheadBatches == 0 {
		c.LookaheadBatches = 1
	}
	return c, nil
}
