package repack

import (
	"bufio"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"sort"
)

// The capture layer records the candidate stream observed during one real
// packing run so that arbitrary packing policies can be replayed offline
// (without re-executing the EVM) against the exact same input. This is the
// only practical way to sweep many policy variants on the 67M corpus: a real
// run mutates the ~400 GB state snapshot and would otherwise require a full
// restore between every experiment.
//
// What is captured per candidate is everything a policy reads from a
// Candidate: the gas limit (tx.Gas()), the scheduler gas (Metadata.GasUsed)
// and how much of it is deferred (Metadata.DeferredGas), the read/write access
// sets, plus the consensus receipt gas that feeds the
// utilization numerator (block.GasUsed()). Access keys are interned to 64-bit
// FNV-1a hashes; policies only test set membership/equality, never interpret
// the key bytes, so the hash is a lossless substitute and keeps the dump small.
//
// Fidelity caveat: the real builder re-observes a candidate on every pending
// replay, so its metadata can drift slightly with the grouping the policy
// chooses (warm vs cold slots, etc.). The capture records each candidate's
// FIRST observation and treats it as fixed across all offline replays. For
// relative policy comparison on the same corpus this is the standard,
// accepted approximation; offline replay of the baseline policy is validated
// against the real summary to bound the error.

// CaptureEvent is one entry in the capture stream: either a source-block
// header (BatchHeader != nil) or a candidate observation (Candidate != nil).
type CaptureEvent struct {
	Batch     *BatchHeader
	Candidate *CandidateRecord
}

// BatchHeader marks the start of a source block's transactions in the stream.
// One EndTxnBatch boundary is implied immediately before each BatchHeader
// (and at end-of-stream), mirroring pack/main.go's per-source-block loop.
type BatchHeader struct {
	Height    uint64
	SourceTxs int
	SourceGas uint64
}

// CandidateRecord is the captured, EVM-independent view of one candidate.
type CandidateRecord struct {
	Sequence      uint64
	BatchID       uint64
	Index         int    // position within the source block (Candidate.SourceIndex)
	GasLimit      uint64 // tx.Gas()
	SchedulerGas  uint64 // Metadata.GasUsed (what the tx counts for against a worker's gas limit)
	DeferredGas   uint64 // Metadata.DeferredGas (the part of SchedulerGas off the worker clock)
	ReceiptGas    uint64 // receipt.GasUsed (utilization numerator)
	SenderHash    uint64 // FNV-64 of the sender address (identity only)
	ReadKeys      []uint64
	WriteKeys     []uint64 // non-commutative writes
	CommWriteKeys []uint64 // commutative balance-delta writes (see TxMetadata.CommWriteSet)
}

// hashAccessKey interns a policy access key string into a 64-bit value. The
// policy treats keys opaquely, so collisions only matter at 2^-64 odds.
func hashAccessKey(key string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	return h.Sum64()
}

func hashAccessSet(set AccessSet) []uint64 {
	if len(set) == 0 {
		return nil
	}
	out := make([]uint64, 0, len(set))
	for k := range set {
		out = append(out, hashAccessKey(k))
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// CaptureWriter streams capture events to a gob-encoded file.
type CaptureWriter struct {
	f   *os.File
	w   *bufio.Writer
	enc *gob.Encoder
}

func NewCaptureWriter(path string) (*CaptureWriter, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create capture file %q: %w", path, err)
	}
	w := bufio.NewWriterSize(f, 1<<20)
	return &CaptureWriter{f: f, w: w, enc: gob.NewEncoder(w)}, nil
}

// WriteBatchHeader records a source-block boundary.
func (c *CaptureWriter) WriteBatchHeader(height uint64, sourceTxs int, sourceGas uint64) error {
	if c == nil {
		return nil
	}
	return c.enc.Encode(CaptureEvent{Batch: &BatchHeader{Height: height, SourceTxs: sourceTxs, SourceGas: sourceGas}})
}

// ObserveCandidate records one candidate's first observation.
func (c *CaptureWriter) ObserveCandidate(candidate Candidate) error {
	if c == nil {
		return nil
	}
	rec := &CandidateRecord{
		Sequence:      candidate.Sequence,
		BatchID:       candidate.BatchID,
		Index:         candidate.SourceIndex,
		GasLimit:      candidate.Tx.Gas(),
		SchedulerGas:  candidate.Metadata.GasUsed,
		DeferredGas:   candidate.Metadata.DeferredGas,
		SenderHash:    hashAccessKey(string(candidate.Sender.Bytes())),
		ReadKeys:      hashAccessSet(candidate.Metadata.ReadSet),
		WriteKeys:     hashAccessSet(candidate.Metadata.WriteSet),
		CommWriteKeys: hashAccessSet(candidate.Metadata.CommWriteSet),
	}
	if candidate.receipt != nil {
		rec.ReceiptGas = candidate.receipt.GasUsed
	}
	return c.enc.Encode(CaptureEvent{Candidate: rec})
}

func (c *CaptureWriter) Close() error {
	if c == nil {
		return nil
	}
	if err := c.w.Flush(); err != nil {
		c.f.Close()
		return err
	}
	return c.f.Close()
}

// ReadCaptureStream loads an entire capture file into memory.
func ReadCaptureStream(path string) ([]CaptureEvent, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open capture file %q: %w", path, err)
	}
	defer f.Close()
	dec := gob.NewDecoder(bufio.NewReaderSize(f, 1<<20))
	var events []CaptureEvent
	for {
		var ev CaptureEvent
		if err := dec.Decode(&ev); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("decode capture event: %w", err)
		}
		events = append(events, ev)
	}
	return events, nil
}
