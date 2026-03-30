package repack

import (
	"encoding/json"
	"fmt"
	"os"
)

type Summary struct {
	Policy                   string      `json:"policy"`
	Constraints              Constraints `json:"constraints"`
	SourceBlockCount         int         `json:"source_block_count"`
	SourceTxCount            int         `json:"source_tx_count"`
	SourceTotalGas           uint64      `json:"source_total_gas"`
	PackedBlockCount         int         `json:"packed_block_count"`
	PackedTxCount            int         `json:"packed_tx_count"`
	PackedTotalGas           uint64      `json:"packed_total_gas"`
	PaddingGas               uint64      `json:"padding_gas"`
	AveragePackedBlockGas    float64     `json:"average_packed_block_gas"`
	AveragePackedUtilization float64     `json:"average_packed_utilization"`
	MaxPackedBlockGas        uint64      `json:"max_packed_block_gas"`
}

// SummaryBuilder incrementally aggregates source-chain and packed-block metrics.
type SummaryBuilder struct {
	summary          Summary
	totalUtilization float64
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

// ObserveSourceBlock records source-chain block statistics before repacking.
func (b *SummaryBuilder) ObserveSourceBlock(blockTxCount int, blockGasUsed uint64) {
	b.summary.SourceBlockCount++
	b.summary.SourceTxCount += blockTxCount
	b.summary.SourceTotalGas += blockGasUsed
}

// ObservePackedBlock records one emitted packed block in the running summary.
func (b *SummaryBuilder) ObservePackedBlock(block PackedBlock) {
	var gasUsed uint64
	for _, packedTx := range block.Txs {
		tx := packedTx.Candidate.Tx
		gasUsed += packedTx.Candidate.Metadata.EffectiveGas(tx.Gas())
	}
	paddingGas := block.PaddingGas(b.summary.Constraints.QueueGasLimit)

	b.summary.PackedBlockCount++
	b.summary.PackedTxCount += len(block.Txs)
	b.summary.PackedTotalGas += gasUsed
	b.summary.PaddingGas += paddingGas
	if gasUsed > b.summary.MaxPackedBlockGas {
		b.summary.MaxPackedBlockGas = gasUsed
	}
	if b.summary.Constraints.BlockGasLimit > 0 {
		b.totalUtilization += float64(gasUsed+paddingGas) / float64(b.summary.Constraints.BlockGasLimit)
	}
}

// Summary returns the finalized aggregate metrics collected so far.
func (b *SummaryBuilder) Summary() Summary {
	summary := b.summary
	if summary.PackedBlockCount > 0 {
		summary.AveragePackedBlockGas = float64(summary.PackedTotalGas+summary.PaddingGas) / float64(summary.PackedBlockCount)
		summary.AveragePackedUtilization = b.totalUtilization / float64(summary.PackedBlockCount)
	}
	return summary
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
