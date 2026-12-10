package repack

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"strconv"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/libevm/core/types"
)

type Summary struct {
	Policy           string      `json:"policy"`
	Constraints      Constraints `json:"constraints"`
	SourceBlockCount int         `json:"source_block_count"`
	SourceTxCount    int         `json:"source_tx_count"`
	SourceTotalGas   uint64      `json:"source_total_gas"`
	PackedBlockCount int         `json:"packed_block_count"`
	// ForcedBlockCount is how many emitted blocks the builder force-sealed
	// (ForceEmitCurrent) at a max-age boundary or at Finish, as opposed to the
	// policy sealing them naturally when they filled; see EmittedBlock.Forced. It
	// measures how often the age bound binds. Forced blocks are typically
	// under-filled, so a high ratio explains low average utilization/IBP.
	ForcedBlockCount         int     `json:"forced_block_count"`
	PackedTxCount            int     `json:"packed_tx_count"`
	PackedTotalGas           uint64  `json:"packed_total_gas"`
	PaddingGas               uint64  `json:"padding_gas"`
	AveragePackedBlockGas    float64 `json:"average_packed_block_gas"`
	AveragePackedUtilization float64 `json:"average_packed_utilization"`
	MaxPackedBlockGas        uint64  `json:"max_packed_block_gas"`
	// Intra-block parallelism (IBP) = block tx count / longest dependency chain.
	// AverageIBP is the mean over emitted blocks; AggregateIBP weights by tx
	// count (total txs / total longest-chain length); MaxLongestChain is the
	// worst single-block critical path observed. Higher IBP => more parallelism.
	AverageIBP        float64 `json:"average_ibp"`
	AggregateIBP      float64 `json:"aggregate_ibp"`
	TotalLongestChain int     `json:"total_longest_chain"`
	MaxLongestChain   int     `json:"max_longest_chain"`
	// The same three figures with the dependency chain weighted by scheduler
	// gas instead of transaction count (see IBPRecord.IBPGas): AverageIBPGas
	// is the mean of per-block IBPGas over emitted blocks, AggregateIBPGas is
	// PackedTotalGas over TotalLongestGasChain, and MaxLongestGasChain the
	// worst single-block gas critical path. Blocks whose policy did not
	// compute a gas chain (LongestGasChain 0) count as IBPGas 0 in the
	// average and add nothing to the total, as for the ibp.csv column.
	AverageIBPGas        float64 `json:"average_ibp_gas"`
	AggregateIBPGas      float64 `json:"aggregate_ibp_gas"`
	TotalLongestGasChain uint64  `json:"total_longest_gas_chain"`
	MaxLongestGasChain   uint64  `json:"max_longest_gas_chain"`
	// Filler transactions (Candidate.IsFiller) placed from the builder's filler
	// source. They are included in every figure above: PackedTxCount,
	// PackedTotalGas, utilization and IBP describe the blocks the executor sees.
	// PackedFillerGas is scheduler gas, the unit of PackedTotalGas, so stream gas
	// is PackedTotalGas - PackedFillerGas. AverageStreamUtilization is
	// AveragePackedUtilization with filler gas taken out of each block's
	// numerator (see IBPRecord.StreamUtilization): the packing quality of the
	// real workload. With no fillers it equals AveragePackedUtilization.
	PackedFillerTxCount int    `json:"packed_filler_tx_count"`
	PackedFillerGas     uint64 `json:"packed_filler_gas"`
	// PackedFillerGasUsed is the gas the fillers actually used, summed from
	// their receipts (the unit of a block's GasUsed), as opposed to the
	// scheduler gas above; PackedTotalGasUsed is the same sum over every
	// emitted block's GasUsed, so PackedFillerGasUsed / PackedTotalGasUsed is
	// the fillers' share of the gas the executor runs. Fillers without a
	// receipt and emissions without a block (a run without execution)
	// contribute nothing to either.
	PackedFillerGasUsed      uint64  `json:"packed_filler_gas_used"`
	PackedTotalGasUsed       uint64  `json:"packed_total_gas_used"`
	AverageStreamUtilization float64 `json:"average_stream_utilization"`
	// FillerPasses is how many passes over the input range the filler source
	// made (FillerSourceStats.Passes), 0 with no source. It is repeated at the
	// top level, next to the filler counts, so the three headline filler
	// figures (transactions placed, their gas, passes) sit together.
	FillerPasses int `json:"filler_passes"`
	// FillerSource is the filler source's own report (ReplicaFillerSource),
	// present only when a source was attached; PackedFillerTxCount equals its
	// Placed.
	FillerSource *FillerSourceStats `json:"filler_source,omitempty"`
	// DependencyDAG aggregates the per-block dependency DAGs
	// (EmittedBlock.DependencyDAG), present only when the run asked for them
	// (pack -emit-dag): its presence records that the flag was on, so a replay
	// that finds no DAG keys can tell a run without the flag from a bug.
	DependencyDAG *DependencyDAGSummary `json:"dependency_dag,omitempty"`
}

// DependencyDAGSummary aggregates the read-after-write dependency DAGs of the
// emitted blocks (blockexecutor.DependencyDAG, built by BuildDependencyDAG).
// TotalEdges measures the storage the informed executor's input costs, and
// the longest path is the critical path it cannot shorten. The DAG follows the
// same last-writer rule as the policies' LongestChain, so TotalLongestPath
// equals Summary.TotalLongestChain for cross-worker blocks. sequential_fill
// and very_bad ignore commutative delta writers in their chains, so for them
// the DAG's path is never smaller and exceeds the chain only when a read's
// deltas since the last absolute write sit deeper than that writer.
type DependencyDAGSummary struct {
	// Blocks counts the emitted blocks that carried a DAG (every block, once
	// the flag is on).
	Blocks int `json:"blocks"`
	// TotalEdges sums the per-block edge counts; AverageEdgesPerTx is
	// TotalEdges over the transactions of the blocks that carried a DAG.
	TotalEdges        int     `json:"total_edges"`
	AverageEdgesPerTx float64 `json:"average_edges_per_tx"`
	// MaxInDegree is the most predecessors any one transaction has.
	MaxInDegree int `json:"max_in_degree"`
	// TotalLongestPath sums the per-block longest paths (the DAG counterpart
	// of TotalLongestChain); MaxLongestPath is the worst single block.
	TotalLongestPath int `json:"total_longest_path"`
	MaxLongestPath   int `json:"max_longest_path"`
	// txCount is the transaction count behind AverageEdgesPerTx.
	txCount int
}

// IBPRecord is one emitted block's intra-block-parallelism datapoint. The slice
// of these (one per block) is the IBP *distribution* — averages alone hide how
// packing spreads conflicts across blocks. Written to ibp.csv. Index is the
// emission order (0-based), which is the TIME axis: a conflict-aware packer
// front-loads parallelizable txns and defers conflicts, so IBP can drift down
// over Index as the parallel work drains — the row order alone records this.
type IBPRecord struct {
	Index        int     `json:"index"`
	Height       uint64  `json:"height"`
	TxCount      int     `json:"tx_count"`
	LongestChain int     `json:"longest_chain"`
	IBP          float64 `json:"ibp"`
	// Gas- and time-weighted variants of the same block: the RAW critical path
	// weighted by consumed gas / per-tx execution nanos. The maximizing chain
	// differs from LongestChain, so IBPGas/IBPTime expose whether the parallelizable
	// txns are the cheap ones. Zero when the policy did not compute the weights.
	TotalGas         uint64  `json:"total_gas"`
	LongestGasChain  uint64  `json:"longest_gas_chain"`
	IBPGas           float64 `json:"ibp_gas"`
	TotalTimeNanos   int64   `json:"total_time_ns"`
	LongestTimeChain int64   `json:"longest_time_chain"`
	IBPTime          float64 `json:"ibp_time"`
	// Utilization is this block's used gas (the gas consumed by all its txns)
	// divided by the total gas the block can hold (the configured per-worker gas
	// limit times the worker count) — the same per-block ratio that AveragePackedUtilization
	// averages. It pairs with IBP so the distribution shows how full each block is,
	// not just how parallel: a high-IBP block that is half-empty packs differently
	// from a full one.
	Utilization float64 `json:"utilization"`
	// Forced is true when the builder force-sealed this block at a max-age
	// boundary or at Finish rather than the policy sealing it naturally when it
	// filled. Lets the IBP distribution separate the two. A forced block that the
	// filler source topped off stays Forced, including when a filler filled it up.
	Forced bool `json:"forced"`
	// FillerTxCount / FillerGas count the block's filler transactions and their
	// scheduler gas (the unit of TotalGas). StreamUtilization is Utilization with
	// the fillers' gas removed from the numerator, in the numerator's own unit:
	// block gas used minus the fillers' receipt gas, or, when there is no block
	// or a filler has no receipt, packed scheduler gas minus the fillers'
	// scheduler gas. Units are never mixed. Without fillers it equals Utilization.
	FillerTxCount     int     `json:"filler_tx_count"`
	FillerGas         uint64  `json:"filler_gas"`
	StreamUtilization float64 `json:"stream_utilization"`
	// DAGEdges, DAGMaxInDegree and DAGLongestPath describe the block's dependency
	// DAG (see DependencyDAGSummary); all zero when the run did not emit DAGs,
	// in which case ibp.csv does not carry the columns either.
	DAGEdges       int `json:"dag_edges"`
	DAGMaxInDegree int `json:"dag_max_in_degree"`
	DAGLongestPath int `json:"dag_longest_path"`
}

// TxLogRecord is one emitted transaction's placement datapoint, written to
// txlog.csv (one row per packed source transaction, in emission order: rows are
// grouped by emitted block, in the block's packed order; filler transactions are
// not logged). It ties a transaction's
// origin (SourceHeight, SourceIndex) to where the repacker put it (BlockHeight,
// Worker, StartGas) and to the block that was open when it arrived
// (ArrivalHeight); BlockHeight - ArrivalHeight is how many blocks it was
// deferred through the pending queue.
type TxLogRecord struct {
	// SourceHeight is the source block the transaction came from
	// (Candidate.BatchID) and SourceIndex its position in that block.
	SourceHeight uint64
	SourceIndex  int
	// ArrivalHeight is the height of the candidate block under construction
	// when the builder first observed the transaction (Candidate.ArrivalHeight).
	ArrivalHeight uint64
	// SchedulerGas is the gas the transaction counts for against a gas limit
	// (Metadata.EffectiveGas: receipt gas plus 2300 of call-stipend headroom per
	// value-transferring call).
	SchedulerGas uint64
	// DeferredGas is the part of SchedulerGas that the deterministic executors
	// defer (Metadata.EffectiveDeferredGas): it counts against the worker's gas
	// limit without advancing its clock. For the policies that emit a schedule,
	// StartGas is a position on that clock, on which the transaction takes
	// SchedulerGas - DeferredGas. On the C-chain gas refunds are disabled since
	// Apricot Phase 1, so the executor's worker clock advances by exactly that
	// less any unspent stipend headroom. The single-lane policies
	// (sequential_fill, very_bad) emit no schedule and lay transactions out by
	// all of SchedulerGas.
	DeferredGas uint64
	// BlockHeight is the emitted block the transaction was placed in; Worker
	// and StartGas are its execution placement (PackedTx.Execute) within it.
	BlockHeight uint64
	Worker      int
	StartGas    uint64
}

// SummaryBuilder incrementally aggregates source-chain and packed-block metrics.
type SummaryBuilder struct {
	summary          Summary
	totalUtilization float64
	// totalStreamUtilization is the sum of per-block stream utilization.
	totalStreamUtilization float64
	totalIBP               float64 // sum of per-block IBP, for the block-averaged mean
	totalIBPGas            float64 // sum of per-block IBPGas, likewise
	// ibp, when set, receives one record per emitted block as it is observed, so
	// the per-block distribution is streamed out instead of buffered (a run can
	// emit many blocks). The aggregate Summary fields are still kept in-memory.
	ibp *IBPCSVWriter
	// txLog, when set, receives one record per packed transaction as its block
	// is emitted (see TxLogRecord).
	txLog *TxLogCSVWriter
}

// NewSummaryBuilder initializes an empty packing summary for the selected policy.
func NewSummaryBuilder(policyName string, constraints Constraints) *SummaryBuilder {
	return &SummaryBuilder{
		summary: Summary{
			Policy:      policyName,
			Constraints: constraints,
		},
	}
}

// SetIBPWriter streams each emitted block's IBP record to w as it is observed.
// Pass nil to disable. The caller owns w and must Close it after packing.
func (b *SummaryBuilder) SetIBPWriter(w *IBPCSVWriter) {
	b.ibp = w
}

// SetTxLogWriter streams one TxLogRecord per packed transaction to w as each
// block is emitted. Pass nil to disable. The caller owns w and must Close it
// after packing.
func (b *SummaryBuilder) SetTxLogWriter(w *TxLogCSVWriter) {
	b.txLog = w
}

// SetFillerSourceStats attaches the filler source's report to the summary.
func (b *SummaryBuilder) SetFillerSourceStats(stats FillerSourceStats) {
	b.summary.FillerSource = &stats
	b.summary.FillerPasses = stats.Passes
}

// ObserveSourceBlock records source-chain block statistics before repacking.
func (b *SummaryBuilder) ObserveSourceBlock(blockTxCount int, blockGasUsed uint64) {
	b.summary.SourceBlockCount++
	b.summary.SourceTxCount += blockTxCount
	b.summary.SourceTotalGas += blockGasUsed
}

// ObserveEmittedBlock records one emitted packed block in the running summary.
// Packed-block metrics are computed from the policy output. Utilization is
// computed against the configured per-worker gas limit times the worker count,
// not the emitted block header's gas limit (which is set by Coreth's ACP-176
// rule and would otherwise dominate the denominator).
func (b *SummaryBuilder) ObserveEmittedBlock(packed PackedBlock, block *types.Block, forced bool) error {
	return b.ObserveEmittedBlockWithDAG(packed, block, forced, nil)
}

// ObserveEmittedBlockWithDAG is ObserveEmittedBlock for a block that carries
// its dependency DAG (EmittedBlock.DependencyDAG): the DAG's edge count, max
// in-degree and longest path go into Summary.DependencyDAG and the block's IBP
// record. A nil dag records nothing extra.
func (b *SummaryBuilder) ObserveEmittedBlockWithDAG(packed PackedBlock, block *types.Block, forced bool, dag *blockexecutor.DependencyDAG) error {
	var packedGasUsed uint64
	var packedTimeNanos int64
	var (
		fillerTxCount        int
		fillerSchedulerGas   uint64
		fillerReceiptGas     uint64
		fillerMissingReceipt bool
	)
	for _, packedTx := range packed.Txs {
		cand := packedTx.Candidate
		schedulerGas := cand.Metadata.EffectiveGas(cand.Tx.Gas())
		packedGasUsed += schedulerGas
		packedTimeNanos += cand.Metadata.ExecNanos
		if cand.IsFiller() {
			fillerTxCount++
			fillerSchedulerGas += schedulerGas
			if cand.receipt != nil {
				fillerReceiptGas += cand.receipt.GasUsed
			} else {
				fillerMissingReceipt = true
			}
		}
	}
	paddingGas := packed.PaddingGas(b.summary.Constraints.GasLimit)
	utilizationGasUsed := packedGasUsed
	utilizationGasLimit := packed.GasLimit * b.summary.Constraints.Workers
	if block != nil {
		utilizationGasUsed = block.GasUsed()
	}
	// Stream gas: the utilization numerator without the fillers, all-or-nothing
	// in one unit. Receipt gas when the numerator is the block's gas used and
	// every filler has a receipt; otherwise scheduler gas throughout. The last
	// clause only guards a synthetic block whose header gas is below its fillers'
	// receipt gas; a real block's gas used is the sum of its receipts.
	streamGasUsed := packedGasUsed - fillerSchedulerGas
	if block != nil && !fillerMissingReceipt && fillerReceiptGas <= block.GasUsed() {
		streamGasUsed = block.GasUsed() - fillerReceiptGas
	}

	txCount := len(packed.Txs)
	longestChain := packed.LongestChain
	ibp := 0.0
	if longestChain > 0 {
		ibp = float64(txCount) / float64(longestChain)
	}
	ibpGas := 0.0
	if packed.LongestGasChain > 0 {
		ibpGas = float64(packedGasUsed) / float64(packed.LongestGasChain)
	}
	ibpTime := 0.0
	if packed.LongestTimeChain > 0 {
		ibpTime = float64(packedTimeNanos) / float64(packed.LongestTimeChain)
	}

	// Index is the 0-based emission order; PackedBlockCount is the count after
	// this block, so the index is its pre-increment value.
	index := b.summary.PackedBlockCount
	b.summary.PackedBlockCount++
	if forced {
		b.summary.ForcedBlockCount++
	}
	b.summary.PackedTxCount += txCount
	b.summary.PackedTotalGas += packedGasUsed
	b.summary.PaddingGas += paddingGas
	b.summary.TotalLongestChain += longestChain
	if longestChain > b.summary.MaxLongestChain {
		b.summary.MaxLongestChain = longestChain
	}
	b.totalIBP += ibp
	b.totalIBPGas += ibpGas
	b.summary.TotalLongestGasChain += packed.LongestGasChain
	b.summary.MaxLongestGasChain = max(b.summary.MaxLongestGasChain, packed.LongestGasChain)
	if packedGasUsed > b.summary.MaxPackedBlockGas {
		b.summary.MaxPackedBlockGas = packedGasUsed
	}
	utilization := 0.0
	streamUtilization := 0.0
	if utilizationGasLimit > 0 {
		utilization = float64(utilizationGasUsed) / float64(utilizationGasLimit)
		b.totalUtilization += utilization
		streamUtilization = float64(streamGasUsed) / float64(utilizationGasLimit)
		b.totalStreamUtilization += streamUtilization
	}
	b.summary.PackedFillerTxCount += fillerTxCount
	b.summary.PackedFillerGas += fillerSchedulerGas
	b.summary.PackedFillerGasUsed += fillerReceiptGas
	if block != nil {
		b.summary.PackedTotalGasUsed += block.GasUsed()
	}
	var dagEdges, dagMaxInDegree, dagLongestPath int
	if dag != nil {
		dagEdges = dag.EdgeCount()
		dagMaxInDegree = dag.MaxInDegree()
		dagLongestPath = dag.LongestPath()
		d := b.dependencyDAG()
		d.Blocks++
		d.txCount += dag.TxCount()
		d.TotalEdges += dagEdges
		d.MaxInDegree = max(d.MaxInDegree, dagMaxInDegree)
		d.TotalLongestPath += dagLongestPath
		d.MaxLongestPath = max(d.MaxLongestPath, dagLongestPath)
	}

	// Stream this block's per-transaction placements out as it is emitted.
	if b.txLog != nil {
		blockHeight := packed.Height
		if block != nil {
			blockHeight = block.NumberU64()
		}
		for _, packedTx := range packed.Txs {
			cand := packedTx.Candidate
			if cand.IsFiller() {
				// The tx log records where each source transaction went; a filler
				// has no source block or index. Its slot shows up as a gap in a
				// worker's timeline.
				continue
			}
			if err := b.txLog.Write(TxLogRecord{
				SourceHeight:  cand.BatchID,
				SourceIndex:   cand.SourceIndex,
				ArrivalHeight: cand.ArrivalHeight,
				SchedulerGas:  cand.Metadata.EffectiveGas(cand.Tx.Gas()),
				DeferredGas:   cand.Metadata.EffectiveDeferredGas(),
				BlockHeight:   blockHeight,
				Worker:        packedTx.Execute.WorkerID,
				StartGas:      packedTx.Execute.StartGas,
			}); err != nil {
				return err
			}
		}
	}

	// Stream this block's IBP record out as it is emitted, rather than buffering.
	if b.ibp != nil {
		return b.ibp.Write(IBPRecord{
			Index:             index,
			Height:            packed.Height,
			TxCount:           txCount,
			LongestChain:      longestChain,
			IBP:               ibp,
			TotalGas:          packedGasUsed,
			LongestGasChain:   packed.LongestGasChain,
			IBPGas:            ibpGas,
			TotalTimeNanos:    packedTimeNanos,
			LongestTimeChain:  packed.LongestTimeChain,
			IBPTime:           ibpTime,
			Utilization:       utilization,
			Forced:            forced,
			FillerTxCount:     fillerTxCount,
			FillerGas:         fillerSchedulerGas,
			StreamUtilization: streamUtilization,
			DAGEdges:          dagEdges,
			DAGMaxInDegree:    dagMaxInDegree,
			DAGLongestPath:    dagLongestPath,
		})
	}
	return nil
}

// EnableDependencyDAG records that the run emits dependency DAGs, so
// Summary.DependencyDAG is present even if no block carries one. Blocks
// observed with a DAG enable it on their own.
func (b *SummaryBuilder) EnableDependencyDAG() {
	b.dependencyDAG()
}

func (b *SummaryBuilder) dependencyDAG() *DependencyDAGSummary {
	if b.summary.DependencyDAG == nil {
		b.summary.DependencyDAG = &DependencyDAGSummary{}
	}
	return b.summary.DependencyDAG
}

// Summary returns the finalized aggregate metrics collected so far.
func (b *SummaryBuilder) Summary() Summary {
	summary := b.summary
	if summary.PackedBlockCount > 0 {
		summary.AveragePackedBlockGas = float64(summary.PackedTotalGas+summary.PaddingGas) / float64(summary.PackedBlockCount)
		summary.AveragePackedUtilization = b.totalUtilization / float64(summary.PackedBlockCount)
		summary.AverageStreamUtilization = b.totalStreamUtilization / float64(summary.PackedBlockCount)
		summary.AverageIBP = b.totalIBP / float64(summary.PackedBlockCount)
		summary.AverageIBPGas = b.totalIBPGas / float64(summary.PackedBlockCount)
	}
	if summary.TotalLongestChain > 0 {
		summary.AggregateIBP = float64(summary.PackedTxCount) / float64(summary.TotalLongestChain)
	}
	if summary.TotalLongestGasChain > 0 {
		summary.AggregateIBPGas = float64(summary.PackedTotalGas) / float64(summary.TotalLongestGasChain)
	}
	if d := summary.DependencyDAG; d != nil {
		// Copy so the running totals in the builder stay untouched.
		out := *d
		if out.txCount > 0 {
			out.AverageEdgesPerTx = float64(out.TotalEdges) / float64(out.txCount)
		}
		summary.DependencyDAG = &out
	}
	return summary
}

// IBPCSVWriter streams the per-block IBP distribution to a CSV file, writing one
// row per emitted block as it is produced rather than buffering the whole
// distribution and writing in bulk — important when a run emits many blocks.
type IBPCSVWriter struct {
	f *os.File
	w *csv.Writer
	// dag adds the dependency DAG columns (IBPCSVOptions.DependencyDAG).
	dag bool
}

// IBPCSVOptions selects optional ibp.csv columns. Optional columns are
// appended after the fixed ones and only when asked for, so a run without the
// feature writes the same file as before.
type IBPCSVOptions struct {
	// DependencyDAG appends dag_edges, dag_max_in_degree and dag_longest_path
	// (IBPRecord.DAGEdges and friends) for runs that emit dependency DAGs.
	DependencyDAG bool
}

// NewIBPCSVWriter creates the file and writes the header. Close it when done.
func NewIBPCSVWriter(path string) (*IBPCSVWriter, error) {
	return NewIBPCSVWriterWithOptions(path, IBPCSVOptions{})
}

// NewIBPCSVWriterWithOptions is NewIBPCSVWriter with optional columns.
func NewIBPCSVWriterWithOptions(path string, opts IBPCSVOptions) (*IBPCSVWriter, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create ibp csv %q: %w", path, err)
	}
	w := csv.NewWriter(f)
	header := []string{
		"block_index", "height", "tx_count", "longest_chain", "ibp",
		"total_gas", "longest_gas_chain", "ibp_gas",
		"total_time_ns", "longest_time_chain", "ibp_time", "utilization", "forced",
		// Appended last: every consumer reads columns by name.
		"filler_tx_count", "filler_gas", "stream_utilization",
	}
	if opts.DependencyDAG {
		header = append(header, "dag_edges", "dag_max_in_degree", "dag_longest_path")
	}
	if err := w.Write(header); err != nil {
		f.Close()
		return nil, fmt.Errorf("write ibp csv header: %w", err)
	}
	return &IBPCSVWriter{f: f, w: w, dag: opts.DependencyDAG}, nil
}

// Write appends one block's record. It buffers via csv.Writer; Close flushes.
func (c *IBPCSVWriter) Write(r IBPRecord) error {
	row := []string{
		strconv.Itoa(r.Index),
		strconv.FormatUint(r.Height, 10),
		strconv.Itoa(r.TxCount),
		strconv.Itoa(r.LongestChain),
		strconv.FormatFloat(r.IBP, 'f', 4, 64),
		strconv.FormatUint(r.TotalGas, 10),
		strconv.FormatUint(r.LongestGasChain, 10),
		strconv.FormatFloat(r.IBPGas, 'f', 4, 64),
		strconv.FormatInt(r.TotalTimeNanos, 10),
		strconv.FormatInt(r.LongestTimeChain, 10),
		strconv.FormatFloat(r.IBPTime, 'f', 4, 64),
		strconv.FormatFloat(r.Utilization, 'f', 4, 64),
		boolToInt(r.Forced),
		strconv.Itoa(r.FillerTxCount),
		strconv.FormatUint(r.FillerGas, 10),
		strconv.FormatFloat(r.StreamUtilization, 'f', 4, 64),
	}
	if c.dag {
		row = append(row,
			strconv.Itoa(r.DAGEdges),
			strconv.Itoa(r.DAGMaxInDegree),
			strconv.Itoa(r.DAGLongestPath),
		)
	}
	return c.w.Write(row)
}

// Close flushes and closes the file.
func (c *IBPCSVWriter) Close() error {
	c.w.Flush()
	if err := c.w.Error(); err != nil {
		c.f.Close()
		return fmt.Errorf("flush ibp csv: %w", err)
	}
	return c.f.Close()
}

// TxLogCSVWriter streams the per-transaction placement log (TxLogRecord) to a
// CSV file, one row per packed transaction as its block is emitted. A full-corpus
// run writes one row per source transaction, so the file is large; it is opt-in
// (-txlog-file).
type TxLogCSVWriter struct {
	f *os.File
	w *csv.Writer
}

// NewTxLogCSVWriter creates the file and writes the header. Close it when done.
func NewTxLogCSVWriter(path string) (*TxLogCSVWriter, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create txlog csv %q: %w", path, err)
	}
	w := csv.NewWriter(bufio.NewWriterSize(f, 1<<20))
	if err := w.Write([]string{
		"src_height", "src_index", "arrival_height", "sched_gas",
		"block_height", "worker", "start_gas", "deferred_gas",
	}); err != nil {
		f.Close()
		return nil, fmt.Errorf("write txlog csv header: %w", err)
	}
	return &TxLogCSVWriter{f: f, w: w}, nil
}

// Write appends one transaction's record. It buffers via csv.Writer; Close flushes.
func (c *TxLogCSVWriter) Write(r TxLogRecord) error {
	return c.w.Write([]string{
		strconv.FormatUint(r.SourceHeight, 10),
		strconv.Itoa(r.SourceIndex),
		strconv.FormatUint(r.ArrivalHeight, 10),
		strconv.FormatUint(r.SchedulerGas, 10),
		strconv.FormatUint(r.BlockHeight, 10),
		strconv.Itoa(r.Worker),
		strconv.FormatUint(r.StartGas, 10),
		strconv.FormatUint(r.DeferredGas, 10),
	})
}

// Close flushes and closes the file.
func (c *TxLogCSVWriter) Close() error {
	c.w.Flush()
	if err := c.w.Error(); err != nil {
		c.f.Close()
		return fmt.Errorf("flush txlog csv: %w", err)
	}
	return c.f.Close()
}

func boolToInt(b bool) string {
	if b {
		return "1"
	}
	return "0"
}

// WriteSummary writes a JSON summary to disk.
func WriteSummary(path string, summary Summary) error {
	raw, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal summary: %w", err)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		return fmt.Errorf("write summary %q: %w", path, err)
	}
	return nil
}
