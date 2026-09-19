package repack

import (
	"fmt"
	"math"
	"math/rand/v2"

	"github.com/ava-labs/libevm/core/types"
)

// BlockRangeReader opens one pass over the block range the packer is
// streaming and yields its blocks in height order. The ReplicaFillerSource
// calls it once per pass. Every call must yield fresh *types.Transaction
// objects (a fresh decode, not a replayed slice of pointers): the builder's
// double-offer check keys on object identity, and a second pass can begin
// inside the fill in which the first pass's last filler was declined. See
// doc/done/filler_generation_design.md.
type BlockRangeReader func() (<-chan DecodedBlockResult, error)

// FillerSourceStats is what a ReplicaFillerSource reports about a run, written
// to summary.json as "filler_source" when a source was attached.
type FillerSourceStats struct {
	// Ratio is the configured rate p, Seed the RNG seed.
	Ratio float64 `json:"ratio"`
	Seed  uint64  `json:"seed"`
	// Passes is the number of passes over the range started.
	Passes int `json:"passes"`
	// Scanned counts transactions the cursor moved past (offered or skipped by
	// the draw); Offered the fillers handed to the builder; Placed and Declined
	// the builder's reports, so Offered == Placed + Declined once the run is
	// done.
	Scanned  uint64 `json:"scanned"`
	Offered  uint64 `json:"offered"`
	Placed   uint64 `json:"placed"`
	Declined uint64 `json:"declined"`
	// MaxWalk is the longest walk inside one fill: the most fillers handed out
	// in a row up to and including the one that was placed (or up to the end
	// of the fill), so a fill that places every filler at once reports 1. The
	// walk counter is reset by Placed and by Declined; declines are reported
	// only after a fill, so the counter never spans two fills.
	MaxWalk int `json:"max_walk"`
	// Exhausted is whether the range genuinely ran dry (never set on an error
	// stop). ExhaustedAtSourceHeight is the source block height of the batch
	// being processed when it did, recorded by the caller (the source sees no
	// heights): end + 1 when it happened inside Finish, 0 when it did not.
	Exhausted               bool   `json:"exhausted"`
	ExhaustedAtSourceHeight uint64 `json:"exhausted_at_source_height"`
}

// ReplicaFillerSource is a FillerSource whose fillers are replicas of the
// transactions in the packer's own input block range, supplied at a tunable
// rate p: the source makes whole passes over the range while a whole unit of
// p remains and a last pass thinned to the fraction (p = 2.5 is two full
// passes and one offering each transaction with probability 0.5). It
// walks the range as a forward cursor and never re-offers: a declined filler
// is dropped, as is one the draw skipped. Design and rationale, including why
// per-sender order is deliberately not kept for replicas, are in
// doc/done/filler_generation_design.md.
//
// Next returns false only when the source is exhausted for good or stopped by
// an error; a missed draw never ends a fill. Errors (a reader failure, a
// sender that cannot be recovered) cannot be returned through FillerSource, so
// the source records the first one, returns false from then on, and exposes it
// through Err; the caller polls Err after every source batch and after Finish.
type ReplicaFillerSource struct {
	reader BlockRangeReader
	signer types.Signer
	// remaining is the rate left for the current pass: p, decremented by one
	// at each restart. Draws happen only while it is below 1.
	remaining float64
	rng       *rand.Rand

	// The cursor: the current pass's channel (nil between passes), the current
	// block's transactions and the index of the next one.
	blocks  <-chan DecodedBlockResult
	current types.Transactions
	index   int

	exhausted bool
	err       error
	walk      int
	stats     FillerSourceStats
}

// ValidateFillerRatio reports whether p is a usable rate: finite and
// non-negative. Zero is valid but means "attach no source"; the constructor
// rejects it, so callers check the flag against this and construct only for
// p > 0.
func ValidateFillerRatio(p float64) error {
	if math.IsNaN(p) || math.IsInf(p, 0) {
		return fmt.Errorf("filler ratio must be finite, got %v", p)
	}
	if p < 0 {
		return fmt.Errorf("filler ratio must be non-negative, got %v", p)
	}
	return nil
}

// NewReplicaFillerSource builds a source over reader with rate p > 0 and the
// given RNG seed. signer recovers each offered transaction's sender and must
// agree with the executor's signer for every transaction type in the range,
// since the builder checks the two on every offer.
func NewReplicaFillerSource(reader BlockRangeReader, signer types.Signer, p float64, seed uint64) (*ReplicaFillerSource, error) {
	if err := ValidateFillerRatio(p); err != nil {
		return nil, err
	}
	if p == 0 {
		return nil, fmt.Errorf("filler ratio 0 means no filler source; do not construct one")
	}
	if reader == nil || signer == nil {
		return nil, fmt.Errorf("replica filler source needs a block reader and a signer")
	}
	return &ReplicaFillerSource{
		reader:    reader,
		signer:    signer,
		remaining: p,
		rng:       rand.New(rand.NewPCG(seed, 0)),
		stats:     FillerSourceStats{Ratio: p, Seed: seed},
	}, nil
}

// Next implements FillerSource.
func (s *ReplicaFillerSource) Next() (Filler, bool) {
	if s.exhausted || s.err != nil {
		return Filler{}, false
	}
	for {
		// Move the cursor onto a transaction, opening passes and stepping over
		// empty blocks as needed.
		for s.index >= len(s.current) {
			if s.blocks == nil {
				if s.stats.Passes > 0 {
					// A pass just ended.
					if s.remaining <= 1 {
						s.exhausted = true
						s.stats.Exhausted = true
						return Filler{}, false
					}
					s.remaining--
				}
				blocks, err := s.reader()
				if err != nil {
					s.fail(fmt.Errorf("open filler pass %d: %w", s.stats.Passes+1, err))
					return Filler{}, false
				}
				if blocks == nil {
					// A nil channel would block Next forever.
					s.fail(fmt.Errorf("open filler pass %d: reader returned no channel", s.stats.Passes+1))
					return Filler{}, false
				}
				s.blocks = blocks
				s.stats.Passes++
			}
			result, ok := <-s.blocks
			if !ok {
				s.blocks = nil
				continue
			}
			if result.Err != nil {
				s.fail(fmt.Errorf("filler pass %d: %w", s.stats.Passes, result.Err))
				return Filler{}, false
			}
			s.current = result.Block.Transactions()
			s.index = 0
		}
		tx := s.current[s.index]
		s.index++
		s.stats.Scanned++
		if s.remaining < 1 && s.rng.Float64() >= s.remaining {
			continue
		}
		sender, err := types.Sender(s.signer, tx)
		if err != nil {
			s.fail(fmt.Errorf("recover sender of filler %s: %w", tx.Hash(), err))
			return Filler{}, false
		}
		s.stats.Offered++
		s.walk++
		s.stats.MaxWalk = max(s.stats.MaxWalk, s.walk)
		return Filler{Tx: tx, Sender: sender}, true
	}
}

// Placed implements FillerSource.
func (s *ReplicaFillerSource) Placed(Filler) {
	s.stats.Placed++
	s.walk = 0
}

// Declined implements FillerSource. A declined replica is dropped, not kept.
func (s *ReplicaFillerSource) Declined(Filler) {
	s.stats.Declined++
	s.walk = 0
}

func (s *ReplicaFillerSource) fail(err error) {
	if s.err == nil {
		s.err = err
	}
}

// Err returns the first error that stopped the source, or nil.
func (s *ReplicaFillerSource) Err() error { return s.err }

// Exhausted reports whether the range ran dry (not set on an error stop).
func (s *ReplicaFillerSource) Exhausted() bool { return s.exhausted }

// Stats returns the counters so far. ExhaustedAtSourceHeight is left for the
// caller to fill (see FillerExhaustionTracker).
func (s *ReplicaFillerSource) Stats() FillerSourceStats { return s.stats }

// FillerExhaustionTracker records the source height at which a filler source
// first reported exhaustion. The caller observes the source after every
// batch with that batch's height, and after Finish with end + 1; the first
// observation that sees the source exhausted fixes the height.
type FillerExhaustionTracker struct {
	height uint64
	set    bool
}

// Observe records sourceHeight if exhausted is true and no height is recorded
// yet.
func (t *FillerExhaustionTracker) Observe(exhausted bool, sourceHeight uint64) {
	if exhausted && !t.set {
		t.height = sourceHeight
		t.set = true
	}
}

// Height is the recorded height, or 0 if the source never reported exhaustion.
func (t *FillerExhaustionTracker) Height() uint64 { return t.height }
