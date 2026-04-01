package repack

import "fmt"

type PushResult struct {
	Block             *PackedBlock
	CandidateIncluded bool
}

// Policy incrementally assigns observed source transactions to emitted packed blocks.
type Policy interface {
	Name() string
	PushCandidate(candidate Candidate) (PushResult, error)
	EndSourceBlock() (*PackedBlock, error)
	Finish() (*PackedBlock, error)
}

// NormalizeConstraints fills in default packing limits and validates required ones.
func NormalizeConstraints(c Constraints) (Constraints, error) {
	if c.BlockGasLimit == 0 {
		return c, fmt.Errorf("block gas limit must be non-zero")
	}
	if c.Workers <= 0 {
		c.Workers = 1
	}
	if c.QueueGasLimit == 0 {
		c.QueueGasLimit = c.BlockGasLimit
	}
	if c.LookaheadBlocks <= 0 {
		c.LookaheadBlocks = 1
	}
	return c, nil
}
