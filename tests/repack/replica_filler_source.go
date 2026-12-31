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
// inside the fill in which the first pass's last filler was declined.
type BlockRangeReader func() (<-chan DecodedBlockResult, error)

// FillerControl selects what the ReplicaFillerSource's parameter p limits.
type FillerControl string

const (
	// FillerControlRatio: p is the supply, as a multiple of the stream's
	// transactions. The source makes whole passes over the range while a whole
	// unit of p remains and a last pass thinned to the fraction (each
	// transaction offered with probability p mod 1), then is exhausted.
	// Declined fillers consume supply.
	FillerControlRatio FillerControl = "ratio"
	// FillerControlCount: p is a cap on placed fillers. The source cycles
	// through the range as often as needed, offering every transaction, and
	// hands out nothing once p fillers have been placed. Declined fillers do
	// not consume the cap. A fill that has been handed a whole pass with
	// nothing placed is ended (Next returns false for that fill only), so a
	// policy that declines everything cannot spin the source forever.
	FillerControlCount FillerControl = "count"
)

// ParseFillerControl parses a -filler-control flag value.
func ParseFillerControl(s string) (FillerControl, error) {
	switch FillerControl(s) {
	case FillerControlRatio, FillerControlCount:
		return FillerControl(s), nil
	}
	return "", fmt.Errorf("unknown filler control %q (want %q or %q)", s, FillerControlRatio, FillerControlCount)
}

// FillerSourceStats is what a ReplicaFillerSource reports about a run, written
// to summary.json as "filler_source" when a source was attached.
type FillerSourceStats struct {
	// Control is the control mode and P its parameter: the supply ratio under
	// "ratio", the cap on placed fillers under "count". Seed is the RNG seed
	// (only ratio control draws).
	Control FillerControl `json:"control"`
	P       float64       `json:"p"`
	Seed    uint64        `json:"seed"`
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
	// StarvedFills counts fills ended by count control's bound: a whole pass
	// went by inside one fill without a placement.
	StarvedFills int `json:"starved_fills"`
	// Exhausted is whether the source ran out for good: the range ran dry
	// under ratio control, or the cap was reached under count control (never
	// set on an error stop). ExhaustedAtSourceHeight is the source block height
	// of the batch being processed when it did, recorded by the caller (the
	// source sees no heights): end + 1 when it happened inside Finish, 0 when
	// it did not.
	Exhausted               bool   `json:"exhausted"`
	ExhaustedAtSourceHeight uint64 `json:"exhausted_at_source_height"`
}

// ReplicaFillerSource is a FillerSource whose fillers are replicas of the
// transactions in the packer's own input block range, walked as a forward
// cursor under one of two controls (FillerControl) on the parameter p. It
// never re-offers: a declined filler is dropped, as is one the draw skipped.
//
// The cursor does not track the stream. Once fill demand exceeds p, the early
// forced blocks get the supply and later ones none (Exhausted and
// ExhaustedAtSourceHeight in FillerSourceStats record whether and where it ran
// out). A replica can also run before its original: it executes against
// earlier state, may revert but still uses gas, and can change the original's
// outcome. Per-sender order is not kept: a replica reuses its original's
// sender and already-spent nonce, so it executes only under the repack
// account-check bypass (repackflags.SkipRepackAccountChecks).
//
// Next returns false when the source is exhausted for good, when it was
// stopped by an error, or (count control only) to end a fill that a whole
// pass could not place into; a missed draw never ends a fill. Errors (a
// reader failure, a sender that cannot be recovered) cannot be returned
// through FillerSource, so the source records the first one, returns false
// from then on, and exposes it through Err; the caller polls Err after every
// source batch and after Finish.
type ReplicaFillerSource struct {
	reader  BlockRangeReader
	signer  types.Signer
	control FillerControl
	// remaining is the ratio left for the current pass under ratio control:
	// p, decremented by one at each restart. Draws happen only while it is
	// below 1. Unused under count control.
	remaining float64
	// cap is the placed-filler cap under count control.
	cap uint64
	rng *rand.Rand

	// The cursor: the current pass's channel (nil between passes), the current
	// block's transactions and the index of the next one.
	blocks  <-chan DecodedBlockResult
	current types.Transactions
	index   int
	// passOffered counts hand-outs in the current pass. At a pass end under
	// count control, walk >= passOffered means every hand-out of the pass
	// happened with no Placed or Declined in between, i.e. inside one fill
	// that placed nothing: the starvation bound.
	passOffered uint64

	exhausted bool
	err       error
	walk      int
	stats     FillerSourceStats
}

// maxFillerP bounds p so that uint64(p) is exact on every platform (the Go
// spec leaves out-of-range float-to-integer conversion implementation
// defined); 2^53 is far beyond any useful cap or ratio.
const maxFillerP = float64(1 << 53)

// ValidateFillerP reports whether p is usable under control: finite and
// non-negative for ratio control, a non-negative integer for count control.
// Zero is valid under both but means "attach no source"; the constructor
// rejects it, so callers check the flag against this and construct only for
// p > 0.
func ValidateFillerP(control FillerControl, p float64) error {
	if math.IsNaN(p) || math.IsInf(p, 0) {
		return fmt.Errorf("filler p must be finite, got %v", p)
	}
	if p < 0 {
		return fmt.Errorf("filler p must be non-negative, got %v", p)
	}
	if p > maxFillerP {
		return fmt.Errorf("filler p must be at most %v, got %v", maxFillerP, p)
	}
	switch control {
	case FillerControlRatio:
	case FillerControlCount:
		if p != math.Trunc(p) {
			return fmt.Errorf("filler p under %q control is a cap on placed fillers and must be an integer, got %v", control, p)
		}
	default:
		return fmt.Errorf("unknown filler control %q", control)
	}
	return nil
}

// NewReplicaFillerSource builds a source over reader under control with
// parameter p > 0 and the given RNG seed. signer recovers each offered
// transaction's sender and must agree with the executor's signer for every
// transaction type in the range, since the builder checks the two on every
// offer.
func NewReplicaFillerSource(reader BlockRangeReader, signer types.Signer, control FillerControl, p float64, seed uint64) (*ReplicaFillerSource, error) {
	if err := ValidateFillerP(control, p); err != nil {
		return nil, err
	}
	if p == 0 {
		return nil, fmt.Errorf("filler p of 0 means no filler source; do not construct one")
	}
	if reader == nil || signer == nil {
		return nil, fmt.Errorf("replica filler source needs a block reader and a signer")
	}
	return &ReplicaFillerSource{
		reader:    reader,
		signer:    signer,
		control:   control,
		remaining: p,
		cap:       uint64(p),
		rng:       rand.New(rand.NewPCG(seed, 0)),
		stats:     FillerSourceStats{Control: control, P: p, Seed: seed},
	}, nil
}

// Next implements FillerSource.
func (s *ReplicaFillerSource) Next() (Filler, bool) {
	if s.exhausted || s.err != nil {
		return Filler{}, false
	}
	if s.control == FillerControlCount && s.stats.Placed >= s.cap {
		s.exhaust()
		return Filler{}, false
	}
	for {
		// Move the cursor onto a transaction, opening passes and stepping over
		// empty blocks as needed.
		for s.index >= len(s.current) {
			if s.blocks == nil {
				if s.stats.Passes > 0 {
					// A pass just ended.
					switch s.control {
					case FillerControlRatio:
						if s.remaining <= 1 {
							s.exhaust()
							return Filler{}, false
						}
						s.remaining--
					case FillerControlCount:
						if s.passOffered == 0 {
							// An empty range can never reach the cap.
							s.exhaust()
							return Filler{}, false
						}
						if uint64(s.walk) >= s.passOffered {
							// A whole pass was handed out inside this fill with nothing
							// placed: end the fill rather than spin through the range
							// again. The builder's Declined burst resets walk, so the
							// next fill opens a fresh pass.
							s.stats.StarvedFills++
							return Filler{}, false
						}
					}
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
				s.passOffered = 0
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
		if s.control == FillerControlRatio && s.remaining < 1 && s.rng.Float64() >= s.remaining {
			continue
		}
		sender, err := types.Sender(s.signer, tx)
		if err != nil {
			s.fail(fmt.Errorf("recover sender of filler %s: %w", tx.Hash(), err))
			return Filler{}, false
		}
		s.stats.Offered++
		s.passOffered++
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

func (s *ReplicaFillerSource) exhaust() {
	s.exhausted = true
	s.stats.Exhausted = true
}

func (s *ReplicaFillerSource) fail(err error) {
	if s.err == nil {
		s.err = err
	}
}

// Err returns the first error that stopped the source, or nil.
func (s *ReplicaFillerSource) Err() error { return s.err }

// Exhausted reports whether the source ran out for good: the range ran dry
// under ratio control, or the cap was reached under count control (not set on
// an error stop).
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
