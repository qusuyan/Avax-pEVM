package repack

import (
	"fmt"
	"math/big"

	"github.com/ava-labs/avalanchego/graft/coreth/consensus"
	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/customheader"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/customtypes"
	"github.com/ava-labs/avalanchego/graft/evm/core/state/snapshot"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/consensus/misc/eip4844"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/libevm/stateconf"
)

const defaultRepackedBlockGapSeconds = 10

// BuildOptions configures emitted repacked block materialization.
type BuildOptions struct {
	BlockGasLimit uint64
	BlockWriter   BlockWriter
}

// PackedBlockBuilder owns the live state of the repacked block currently under construction.
type PackedBlockBuilder struct {
	config        *params.ChainConfig
	sourceChain   *core.BlockChain
	parent        *types.Block
	engine        consensus.Engine
	blockGasLimit uint64
	blockWriter   BlockWriter
	chainView     *repackedChainView

	statedb    *state.StateDB
	blockState parallel.BlockState
	header     *types.Header
	evm        *vm.EVM
	usedGas    uint64
	txs        []*types.Transaction
	receipts   types.Receipts
}

// NewPackedBlockBuilder creates a live repacked block builder rooted at the supplied parent block.
func NewPackedBlockBuilder(
	config *params.ChainConfig,
	sourceChain *core.BlockChain,
	parent *types.Block,
	engine consensus.Engine,
	opts *BuildOptions,
) (*PackedBlockBuilder, error) {
	if config == nil {
		return nil, fmt.Errorf("nil chain config")
	}
	if sourceChain == nil {
		return nil, fmt.Errorf("nil source chain")
	}
	if parent == nil {
		return nil, fmt.Errorf("nil parent block")
	}
	if engine == nil {
		return nil, fmt.Errorf("nil consensus engine")
	}
	builder := &PackedBlockBuilder{
		config:      config,
		sourceChain: sourceChain,
		parent:      parent,
		engine:      engine,
	}
	if opts != nil {
		builder.blockGasLimit = opts.BlockGasLimit
		builder.blockWriter = opts.BlockWriter
	}
	builder.chainView = newRepackedChainView(sourceChain, config, parent, engine)
	if err := builder.beginBlock(); err != nil {
		return nil, err
	}
	return builder, nil
}

// Close flushes and closes any optional output writer owned by the builder.
func (b *PackedBlockBuilder) Close() error {
	var firstErr error
	if b == nil {
		return nil
	}
	if b.blockWriter != nil {
		if err := b.blockWriter.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		b.blockWriter = nil
	}
	return firstErr
}

// ObserveCandidate speculatively executes a transaction against the current repacked block state.
func (b *PackedBlockBuilder) ObserveCandidate(executor *Executor, tx *types.Transaction, sourceBlock uint64, sequence uint64) (Candidate, error) {
	if b == nil {
		return Candidate{}, fmt.Errorf("nil packed block builder")
	}
	if executor == nil {
		return Candidate{}, fmt.Errorf("nil executor")
	}
	return executor.ObserveCandidate(
		b.header,
		b.evm,
		b.blockState,
		b.usedGas,
		tx,
		sourceBlock,
		sequence,
		len(b.txs),
	)
}

// CommitCandidate persists a previously observed candidate into the current repacked block state.
func (b *PackedBlockBuilder) CommitCandidate(candidate Candidate) error {
	if b == nil {
		return fmt.Errorf("nil packed block builder")
	}
	if candidate.txState == nil {
		return fmt.Errorf("candidate %s missing tx state", candidate.Tx.Hash())
	}
	if candidate.receipt == nil {
		return fmt.Errorf("candidate %s missing receipt", candidate.Tx.Hash())
	}
	if err := candidate.txState.CommitTxn(); err != nil {
		return fmt.Errorf("commit candidate %s: %w", candidate.Tx.Hash(), err)
	}
	b.txs = append(b.txs, candidate.Tx)
	b.receipts = append(b.receipts, cloneReceipt(candidate.receipt))
	b.usedGas += candidate.receipt.GasUsed
	b.header.GasUsed = b.usedGas
	return nil
}

// EmitCurrent finalizes, commits, and optionally writes the current repacked block.
func (b *PackedBlockBuilder) EmitCurrent() error {
	if b == nil {
		return fmt.Errorf("nil packed block builder")
	}
	if len(b.txs) == 0 {
		return nil
	}
	if err := b.blockState.WriteBack(true); err != nil {
		return fmt.Errorf("write back block state: %w", err)
	}
	block, err := b.engine.FinalizeAndAssemble(b.chainView, b.header, b.parent.Header(), b.statedb, b.txs, nil, b.receipts)
	if err != nil {
		return fmt.Errorf("finalize and assemble block %d: %w", b.header.Number.Uint64(), err)
	}
	snapshotOpt := snapshot.WithBlockHashes(block.Hash(), block.ParentHash())
	triedbOpt := stateconf.WithTrieDBUpdatePayload(block.ParentHash(), block.Hash())
	root, err := b.statedb.Commit(b.header.Number.Uint64(), b.config.IsEIP158(b.header.Number),
		stateconf.WithSnapshotUpdateOpts(snapshotOpt),
		stateconf.WithTrieDBUpdateOpts(triedbOpt))
	if err != nil {
		return fmt.Errorf("commit state for block %d: %w", b.header.Number.Uint64(), err)
	}
	_ = root

	var blobGasPrice *big.Int
	if block.ExcessBlobGas() != nil {
		blobGasPrice = eip4844.CalcBlobFee(*block.ExcessBlobGas())
	}
	if err := b.receipts.DeriveFields(b.config, block.Hash(), block.NumberU64(), block.Time(), block.BaseFee(), blobGasPrice, block.Transactions()); err != nil {
		return fmt.Errorf("derive receipt fields for block %d: %w", block.NumberU64(), err)
	}
	if b.blockWriter != nil {
		if err := b.blockWriter.WriteBlock(block); err != nil {
			return fmt.Errorf("write block %d: %w", block.NumberU64(), err)
		}
	}

	b.parent = block
	b.chainView.AddBlock(block)
	return b.beginBlock()
}

func (b *PackedBlockBuilder) beginBlock() error {
	statedb, err := b.sourceChain.StateAt(b.parent.Root())
	if err != nil {
		return fmt.Errorf("open state at parent root %s: %w", b.parent.Root().Hex(), err)
	}
	header, err := makeRepackedHeader(b.config, b.parent, statedb, b.engine, b.chainView, b.blockGasLimit)
	if err != nil {
		return err
	}
	if err := core.ApplyUpgrades(b.config, &b.parent.Header().Time, core.NewBlockContext(header.Number, header.Time), statedb); err != nil {
		return fmt.Errorf("apply upgrades for block %d: %w", header.Number.Uint64(), err)
	}
	context := core.NewEVMBlockContext(header, b.chainView, nil)
	b.statedb = statedb
	b.blockState = parallel.NewSequentialBlockState(statedb)
	b.header = header
	b.evm = vm.NewEVM(context, vm.TxContext{}, statedb, b.config, vm.Config{})
	b.usedGas = 0
	b.txs = nil
	b.receipts = nil
	return nil
}

func makeRepackedHeader(
	config *params.ChainConfig,
	parent *types.Block,
	statedb *state.StateDB,
	engine consensus.Engine,
	chainView consensus.ChainHeaderReader,
	blockGasLimit uint64,
) (*types.Header, error) {
	time := parent.Time() + defaultRepackedBlockGapSeconds
	timeMS := customtypes.HeaderTimeMilliseconds(parent.Header()) + defaultRepackedBlockGapSeconds*1000

	extra := params.GetExtra(config)
	gasLimit := blockGasLimit
	if gasLimit == 0 {
		gas, err := customheader.GasLimit(extra, parent.Header(), timeMS)
		if err != nil {
			return nil, fmt.Errorf("calculate header gas limit: %w", err)
		}
		gasLimit = gas
	}
	baseFee, err := customheader.BaseFee(extra, parent.Header(), timeMS)
	if err != nil {
		return nil, fmt.Errorf("calculate base fee: %w", err)
	}

	header := &types.Header{
		Root:       statedb.IntermediateRoot(config.IsEIP158(parent.Number())),
		ParentHash: parent.Hash(),
		Coinbase:   parent.Coinbase(),
		Difficulty: engine.CalcDifficulty(chainView, time, parent.Header()),
		GasLimit:   gasLimit,
		Number:     new(big.Int).Add(parent.Number(), common.Big1),
		Time:       time,
		BaseFee:    baseFee,
	}
	if config.IsCancun(header.Number, header.Time) {
		var parentExcessBlobGas uint64
		var parentBlobGasUsed uint64
		if parent.ExcessBlobGas() != nil {
			parentExcessBlobGas = *parent.ExcessBlobGas()
			parentBlobGasUsed = *parent.BlobGasUsed()
		}
		excessBlobGas := eip4844.CalcExcessBlobGas(parentExcessBlobGas, parentBlobGasUsed)
		header.ExcessBlobGas = &excessBlobGas
		header.BlobGasUsed = new(uint64)
		header.ParentBeaconRoot = new(common.Hash)
	}
	if extra.IsGranite(header.Time) {
		headerExtra := customtypes.GetHeaderExtra(header)
		headerExtra.TimeMilliseconds = &timeMS
	}
	return header, nil
}

func cloneReceipt(receipt *types.Receipt) *types.Receipt {
	if receipt == nil {
		return nil
	}
	cloned := *receipt
	if receipt.BlockNumber != nil {
		cloned.BlockNumber = new(big.Int).Set(receipt.BlockNumber)
	}
	if receipt.EffectiveGasPrice != nil {
		cloned.EffectiveGasPrice = new(big.Int).Set(receipt.EffectiveGasPrice)
	}
	if receipt.BlobGasPrice != nil {
		cloned.BlobGasPrice = new(big.Int).Set(receipt.BlobGasPrice)
	}
	if len(receipt.Logs) > 0 {
		cloned.Logs = make([]*types.Log, len(receipt.Logs))
		for i, log := range receipt.Logs {
			if log == nil {
				continue
			}
			logCopy := *log
			if len(log.Topics) > 0 {
				logCopy.Topics = append([]common.Hash(nil), log.Topics...)
			}
			if len(log.Data) > 0 {
				logCopy.Data = append([]byte(nil), log.Data...)
			}
			cloned.Logs[i] = &logCopy
		}
	}
	return &cloned
}

type repackedChainView struct {
	base     *core.BlockChain
	config   *params.ChainConfig
	engine   consensus.Engine
	current  *types.Block
	headers  map[common.Hash]*types.Header
	blocks   map[common.Hash]*types.Block
	byNumber map[uint64]*types.Block
}

func newRepackedChainView(base *core.BlockChain, config *params.ChainConfig, parent *types.Block, engine consensus.Engine) *repackedChainView {
	view := &repackedChainView{
		base:    base,
		config:  config,
		engine:  engine,
		current: parent,
		headers: make(map[common.Hash]*types.Header),
		blocks:  make(map[common.Hash]*types.Block),
		byNumber: map[uint64]*types.Block{
			parent.NumberU64(): parent,
		},
	}
	view.headers[parent.Hash()] = parent.Header()
	view.blocks[parent.Hash()] = parent
	return view
}

func (v *repackedChainView) AddBlock(block *types.Block) {
	if block == nil {
		return
	}
	v.current = block
	v.headers[block.Hash()] = block.Header()
	v.blocks[block.Hash()] = block
	v.byNumber[block.NumberU64()] = block
}

func (v *repackedChainView) Config() *params.ChainConfig { return v.config }
func (v *repackedChainView) Engine() consensus.Engine    { return v.engine }

func (v *repackedChainView) CurrentHeader() *types.Header {
	if v.current != nil {
		return v.current.Header()
	}
	return v.base.CurrentHeader()
}

func (v *repackedChainView) GetHeader(hash common.Hash, number uint64) *types.Header {
	if block, ok := v.byNumber[number]; ok && block.Hash() == hash {
		return block.Header()
	}
	if header, ok := v.headers[hash]; ok && header.Number.Uint64() == number {
		return header
	}
	return v.base.GetHeader(hash, number)
}

func (v *repackedChainView) GetHeaderByNumber(number uint64) *types.Header {
	if block, ok := v.byNumber[number]; ok {
		return block.Header()
	}
	return v.base.GetHeaderByNumber(number)
}

func (v *repackedChainView) GetHeaderByHash(hash common.Hash) *types.Header {
	if header, ok := v.headers[hash]; ok {
		return header
	}
	return v.base.GetHeaderByHash(hash)
}

func (v *repackedChainView) GetBlock(hash common.Hash, number uint64) *types.Block {
	if block, ok := v.byNumber[number]; ok && block.Hash() == hash {
		return block
	}
	if block, ok := v.blocks[hash]; ok && block.NumberU64() == number {
		return block
	}
	return v.base.GetBlock(hash, number)
}
