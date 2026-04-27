package repack

import "fmt"

type PushResult struct {
	EmittedBlock      *PackedBlock
	CandidateIncluded bool
}

// Policy incrementally assigns observed source transactions to emitted packed blocks.
type Policy interface {
	Name() string
	PushCandidate(candidate Candidate) (PushResult, error)
	ForceEmitCurrent() (*PackedBlock, error)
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
