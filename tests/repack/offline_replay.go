package repack

import (
	"encoding/binary"
	"fmt"
	"math/big"
	"strconv"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
)

// offline_replay.go drives the real TxnBatchBuilder + SummaryBuilder + policy
// over a captured candidate stream, substituting a lightweight assembler for
// the EVM-backed one. Because the control flow (pending replay, max-age
// flush, emit triggers) is the production builder unchanged, the only
// approximation is the fixed-metadata caveat documented in capture.go.

// offlineCandidate is a pre-decoded capture record: the synthetic tx the
// builder threads through ProcessTx, plus the metadata and access sets the
// policy reads. Access sets are built once and shared read-only across the
// (possibly many) re-observations a deferred candidate incurs.
type offlineCandidate struct {
	tx           *types.Transaction
	schedulerGas uint64
	deferredGas  uint64
	receiptGas   uint64
	sender       common.Address
	read         AccessSet
	write        AccessSet
	comm         AccessSet
}

var offlineDummyTo = common.HexToAddress("0x00000000000000000000000000000000000f1f0")

func accessSetFromHashes(hashes []uint64) AccessSet {
	if len(hashes) == 0 {
		return nil
	}
	out := make(AccessSet, len(hashes))
	for _, h := range hashes {
		out[strconv.FormatUint(h, 16)] = struct{}{}
	}
	return out
}

func newOfflineCandidate(rec *CandidateRecord) *offlineCandidate {
	var sender common.Address
	binary.BigEndian.PutUint64(sender[:8], rec.SenderHash)
	return &offlineCandidate{
		tx:           types.NewTransaction(rec.Sequence, offlineDummyTo, nil, rec.GasLimit, nil, nil),
		schedulerGas: rec.SchedulerGas,
		deferredGas:  rec.DeferredGas,
		receiptGas:   rec.ReceiptGas,
		sender:       sender,
		read:         accessSetFromHashes(rec.ReadKeys),
		write:        accessSetFromHashes(rec.WriteKeys),
		comm:         accessSetFromHashes(rec.CommWriteKeys),
	}
}

// offlineAssembler implements TxnBatchAssembler without an EVM. ObserveCandidate
// returns the captured metadata; CommitCandidate accumulates the realized
// (receipt) gas; EmitCurrent materializes a header-only block whose GasUsed()
// equals the sum of realized gas — exactly the value the real pipeline's
// applyPackedOrder installs, and the numerator SummaryBuilder reads.
//
// Captured candidates are keyed by the hash of the synthetic tx the replay
// feeds through ProcessTx (see offlineCandidates), so the lookup does not
// depend on the builder's sequence assignment.
type offlineAssembler struct {
	candidates map[common.Hash]*offlineCandidate
	height     uint64
	gasLimit   uint64
	committed  int
}

func newOfflineAssembler(candidates map[common.Hash]*offlineCandidate, startHeight uint64) *offlineAssembler {
	return &offlineAssembler{candidates: candidates, height: startHeight}
}

// offlineCandidates decodes every captured candidate, keyed by its synthetic
// tx hash. The replay loops look each candidate record up by that same hash
// (offlineCandidateKey) to fetch the tx to feed.
func offlineCandidates(events []CaptureEvent) map[common.Hash]*offlineCandidate {
	candidates := make(map[common.Hash]*offlineCandidate)
	for i := range events {
		if rec := events[i].Candidate; rec != nil {
			oc := newOfflineCandidate(rec)
			candidates[oc.tx.Hash()] = oc
		}
	}
	return candidates
}

// offlineCandidateKey is the map key of a captured record in offlineCandidates:
// the hash of the synthetic tx newOfflineCandidate builds for it, which is
// unique per record because the tx nonce is the captured sequence.
func offlineCandidateKey(rec *CandidateRecord) common.Hash {
	return types.NewTransaction(rec.Sequence, offlineDummyTo, nil, rec.GasLimit, nil, nil).Hash()
}

func (a *offlineAssembler) ObserveCandidate(tx *types.Transaction, batchID uint64, sequence uint64) (Candidate, error) {
	oc, ok := a.candidates[tx.Hash()]
	if !ok {
		return Candidate{}, fmt.Errorf("offline replay: no captured candidate for tx %s (sequence %d)", tx.Hash(), sequence)
	}
	return Candidate{
		Tx:       tx,
		Metadata: TxMetadata{GasUsed: oc.schedulerGas, DeferredGas: oc.deferredGas, ReadSet: oc.read, WriteSet: oc.write, CommWriteSet: oc.comm},
		BatchID:  batchID,
		Sequence: sequence,
		Sender:   oc.sender,
		receipt:  &types.Receipt{GasUsed: oc.receiptGas},
	}, nil
}

func (a *offlineAssembler) CommitCandidate(candidate Candidate) error {
	if candidate.receipt == nil {
		return fmt.Errorf("offline replay: candidate %d missing receipt", candidate.Sequence)
	}
	a.committed++
	return nil
}

func (a *offlineAssembler) SetCurrentBlockGasLimit(gasLimit uint64) error {
	a.gasLimit = gasLimit
	return nil
}

func (a *offlineAssembler) CurrentBlockGasLimit() uint64 { return a.gasLimit }

func (a *offlineAssembler) CurrentBlockHeight() uint64 { return a.height }

func (a *offlineAssembler) EmitCurrent(packed *PackedBlock, schedule *blockexecutor.Schedule) (*types.Block, error) {
	_ = schedule
	if a.committed == 0 {
		return nil, nil
	}
	txs := packed.Transactions()
	var gasUsed uint64
	for _, pt := range packed.Txs {
		if pt.Candidate.receipt != nil {
			gasUsed += pt.Candidate.receipt.GasUsed
		}
	}
	header := &types.Header{
		Number:   new(big.Int).SetUint64(a.height),
		GasUsed:  gasUsed,
		GasLimit: a.gasLimit,
	}
	block := types.NewBlockWithHeader(header).WithBody(types.Body{Transactions: txs})
	a.height++
	a.committed = 0
	a.gasLimit = 0
	return block, nil
}

func (a *offlineAssembler) Close() error { return nil }

// ReplayCapture runs the given policy over a captured stream and returns the
// packing summary. See ReplayCaptureDetailed for per-block utilizations.
func ReplayCapture(events []CaptureEvent, policy Policy, constraints Constraints, startHeight uint64) (Summary, error) {
	summary, _, err := ReplayCaptureDetailed(events, policy, constraints, startHeight)
	return summary, err
}

// ReplayCaptureDetailed runs the given policy over a captured stream with the
// default ReplayOptions (FIFO pending order, max-age emission).
// See ReplayCaptureWithOptions for the knobs.
func ReplayCaptureDetailed(events []CaptureEvent, policy Policy, constraints Constraints, startHeight uint64) (Summary, []float64, error) {
	summary, perBlock, _, err := ReplayCaptureWithOptions(events, policy, constraints, startHeight, ReplayOptions{})
	return summary, perBlock, err
}

// ReplayOptions tunes the offline replay's builder behavior.
type ReplayOptions struct {
	PendingOrder PendingOrder
	// Emission selects the boundary strategy; the zero value is EmissionMaxAge.
	Emission EmissionMode
	// EmitDependencyDAG makes the builder derive each emitted block's
	// dependency DAG (TxnBatchBuilder.SetEmitDependencyDAG). The offline
	// assembler stores nothing, so the DAG only feeds the summary.
	EmitDependencyDAG bool
}

// senderNonceViolations counts, within one emitted block (txs in committed /
// validation-position order), how many times a sender's transaction commits
// out of source order. Source order equals nonce order per sender (a sender's
// transactions appear in the source chain in nonce order), so this is the
// offline proxy for per-sender nonce-order violations.
func senderNonceViolations(block *PackedBlock) int {
	last := make(map[common.Address]uint64)
	seen := make(map[common.Address]bool)
	violations := 0
	for _, pt := range block.Txs {
		s := pt.Candidate.Sender
		if seen[s] && pt.Candidate.Sequence <= last[s] {
			violations++
		}
		seen[s] = true
		last[s] = pt.Candidate.Sequence
	}
	return violations
}

// ReplayCaptureWithOptions runs the given policy over a captured stream and
// returns the packing summary plus the per-emitted-block utilization
// (block.GasUsed / per-block capacity), mirroring pack/main.go's
// per-source-block loop: one EndTxnBatch per source block, a final
// EndTxnBatch, then Finish. pendingOrder selects how deferred candidates are
// retried.
func ReplayCaptureWithOptions(events []CaptureEvent, policy Policy, constraints Constraints, startHeight uint64, opts ReplayOptions) (Summary, []float64, int, error) {
	candidates := offlineCandidates(events)
	assembler := newOfflineAssembler(candidates, startHeight)
	builder := NewTxnBatchBuilder(policy, assembler, constraints.LookaheadBatches)
	builder.SetPendingOrder(opts.PendingOrder)
	builder.SetEmitDependencyDAG(opts.EmitDependencyDAG)
	if err := builder.SetEmissionMode(opts.Emission); err != nil {
		return Summary{}, nil, 0, err
	}
	summaryBuilder := NewSummaryBuilder(policy.Name(), constraints)
	if opts.EmitDependencyDAG {
		summaryBuilder.EnableDependencyDAG()
	}

	var perBlockUtil []float64
	nonceViolations := 0
	observe := func(emitted []*EmittedBlock) {
		for _, eb := range emitted {
			// No IBP writer is set here, so ObserveEmittedBlock never errors.
			_ = summaryBuilder.ObserveEmittedBlockWithDAG(*eb.Packed, eb.Block, eb.Forced, eb.DependencyDAG)
			capacity := eb.Packed.GasLimit * constraints.Workers
			if capacity > 0 {
				perBlockUtil = append(perBlockUtil, float64(eb.Block.GasUsed())/float64(capacity))
			}
			nonceViolations += senderNonceViolations(eb.Packed)
		}
	}

	firstBatch := true
	// curBatchHeight tracks the height of the batch currently being fed, so each
	// EndTxnBatch (which closes the batch seen before the next header) carries its
	// source height; the max-age strategy ages transactions by it.
	var curBatchHeight uint64
	for i := range events {
		ev := events[i]
		if ev.Batch != nil {
			if !firstBatch {
				emitted, err := builder.EndTxnBatch(curBatchHeight)
				if err != nil {
					return Summary{}, nil, 0, err
				}
				observe(emitted)
			}
			firstBatch = false
			curBatchHeight = ev.Batch.Height
			summaryBuilder.ObserveSourceBlock(ev.Batch.SourceTxs, ev.Batch.SourceGas)
			continue
		}
		rec := ev.Candidate
		oc := candidates[offlineCandidateKey(rec)]
		emitted, err := builder.ProcessTx(oc.tx, rec.BatchID, rec.Index)
		if err != nil {
			return Summary{}, nil, 0, err
		}
		observe(emitted)
	}
	if !firstBatch {
		emitted, err := builder.EndTxnBatch(curBatchHeight)
		if err != nil {
			return Summary{}, nil, 0, err
		}
		observe(emitted)
	}
	emitted, err := builder.Finish()
	if err != nil {
		return Summary{}, nil, 0, err
	}
	observe(emitted)

	return summaryBuilder.Summary(), perBlockUtil, nonceViolations, nil
}
