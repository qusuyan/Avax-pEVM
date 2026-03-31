package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/ava-labs/avalanchego/api/metrics"
	"github.com/ava-labs/avalanchego/database/leveldb"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm"
	"github.com/ava-labs/avalanchego/tests"
	"github.com/ava-labs/avalanchego/tests/reexecute"
	"github.com/ava-labs/avalanchego/tests/repack"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/log"
	"github.com/ava-labs/libevm/rlp"
)

var (
	blockDirArg         string
	currentStateDirArg  string
	endBlockArg         uint64
	chanSizeArg         int
	policyArg           string
	workersArg          int
	blockGasLimitArg    uint64
	queueGasLimitArg    uint64
	lookaheadBlocksArg  int
	repackedBlockDirArg string
	// configJSONArg       string
	summaryFileArg string
)

func init() {
	flag.StringVar(&blockDirArg, "block-dir", "", "LevelDB directory containing height-keyed block bytes.")
	flag.StringVar(&currentStateDirArg, "current-state-dir", "", "Directory containing the VM state snapshot (db and chain-data-dir).")
	flag.Uint64Var(&endBlockArg, "end-block", 1, "End block height to read (inclusive).")
	flag.IntVar(&chanSizeArg, "chan-size", 100, "Buffer size for the block stream.")
	flag.StringVar(&policyArg, "policy", "sequential_fill", "Packing policy to use: sequential_fill or conflict_aware.")
	flag.IntVar(&workersArg, "workers", 1, "Number of worker queues available to the packer.")
	flag.Uint64Var(&blockGasLimitArg, "block-gas-limit", 0, "Block gas limit used by the packer.")
	flag.Uint64Var(&queueGasLimitArg, "queue-gas-limit", 0, "Per-queue gas limit for the conflict-aware packer. Defaults to block gas limit.")
	flag.IntVar(&lookaheadBlocksArg, "lookahead-blocks", 1, "Number of source blocks visible in each ingestion window.")
	flag.StringVar(&repackedBlockDirArg, "repacked-block-dir", "", "Optional LevelDB directory to write emitted repacked blocks.")
	// flag.StringVar(&configJSONArg, "config", `{}`, "JSON VM config passed to the C-Chain VM.")
	flag.StringVar(&summaryFileArg, "summary-file", "", "Optional path to write the packing summary JSON.")
	flag.Parse()
}

func main() {
	evm.RegisterAllLibEVMExtras()

	tc := tests.NewTestContext(tests.NewDefaultLogger("repack-pack"))
	defer tc.RecoverAndExit()

	r := require.New(tc)

	if blockDirArg == "" {
		r.FailNow("block-dir must be provided")
	}
	if currentStateDirArg == "" {
		r.FailNow("current-state-dir must be provided")
	}

	ctx := tc.GetDefaultContextParent()
	prefixGatherer := metrics.NewPrefixGatherer()
	vmMultiGatherer := metrics.NewPrefixGatherer()
	r.NoError(prefixGatherer.Register("avalanche_evm", vmMultiGatherer))
	meterVMRegistry := prometheus.NewRegistry()
	r.NoError(prefixGatherer.Register("avalanche_meterchainvm", meterVMRegistry))

	var (
		vmDBDir      = filepath.Join(currentStateDirArg, "db")
		chainDataDir = filepath.Join(currentStateDirArg, "chain-data-dir")
	)

	dbLogger := tests.NewDefaultLogger("db")
	dbRegistry := prometheus.NewRegistry()
	db, err := leveldb.New(vmDBDir, nil, dbLogger, dbRegistry)
	r.NoError(err)

	configJSONArg := `{
		"state-scheme": "firewood",
		"snapshot-cache": 0,
		"pruning-enabled": true,
		"state-sync-enabled": false
	}` // default firewood scheme

	vm, err := reexecute.OpenMainnetCChainCorethVM(ctx,
		db,
		chainDataDir,
		[]byte(configJSONArg),
		vmMultiGatherer,
		meterVMRegistry)
	r.NoError(err)
	r.NotNil(vm, "vm initlization returned nil VM")
	defer func() {
		log.Info("shutting down VM")
		r.NoError(vm.Shutdown(ctx))
	}()

	evm := vm.InnerVM.(*evm.VM)
	executor := repack.NewExecutor(evm.BlockChain())
	parentId, err := vm.LastAccepted(ctx)
	r.NoError(err)
	parentBlock, err := vm.GetBlock(ctx, parentId)
	r.NoError(err)
	startBlock := uint64(1)
	if parentBlock != nil {
		startBlock = parentBlock.Height() + 1
	}

	constraints, err := repack.NormalizeConstraints(repack.Constraints{
		Workers:         workersArg,
		BlockGasLimit:   blockGasLimitArg,
		QueueGasLimit:   queueGasLimitArg,
		LookaheadBlocks: lookaheadBlocksArg,
	})
	r.NoError(err)
	policy, err := parsePolicy(policyArg, constraints)
	r.NoError(err)
	if policy.Name() != "sequential_fill" {
		r.FailNow("the live repack builder path currently supports only sequential_fill")
	}

	var writer repack.BlockWriter
	if repackedBlockDirArg != "" {
		levelDBWriter, err := repack.NewLevelDBBlockWriter(repackedBlockDirArg)
		r.NoError(err)
		writer = levelDBWriter
	}
	parentNumber := startBlock - 1
	parent := evm.BlockChain().GetBlockByNumber(parentNumber)
	r.NotNil(parent, "missing parent block %d for repacked output", parentNumber)

	packedBlockBuilder, err := repack.NewPackedBlockBuilder(
		evm.BlockChain().Config(),
		evm.BlockChain(),
		parent,
		evm.BlockChain().Engine(),
		&repack.BuildOptions{
			BlockGasLimit: constraints.BlockGasLimit,
			BlockWriter:   writer,
		},
	)
	r.NoError(err)
	defer func() {
		r.NoError(packedBlockBuilder.Close())
	}()

	log.Info("Packing blocks", "start", startBlock, "end", endBlockArg)

	blockChan, err := reexecute.CreateBlockChanFromLevelDB(tc, blockDirArg, startBlock, endBlockArg, chanSizeArg)
	r.NoError(err)

	summaryBuilder := repack.NewSummaryBuilder(policy.Name(), constraints)
	var nextSequence uint64
	for result := range blockChan {
		r.NoError(result.Err)
		block := new(types.Block)
		err = rlp.DecodeBytes(result.BlockBytes, block)
		r.NoError(err, "parse block %d", result.Height)
		summaryBuilder.ObserveSourceBlock(len(block.Transactions()), block.GasUsed())

		if result.Height%1000 == 0 {
			log.Info("Processing block", "height", result.Height)
		}

		for _, tx := range block.Transactions() {
			candidate, err := packedBlockBuilder.ObserveCandidate(executor, tx, block.NumberU64(), nextSequence)
			r.NoError(err)
			nextSequence++
			packed, err := policy.PushCandidate(candidate)
			r.NoError(err)
			emitCurrentBlocks(r, summaryBuilder, packedBlockBuilder, packed)
			r.NoError(packedBlockBuilder.CommitCandidate(candidate))
		}
		packed, err := policy.EndSourceBlock()
		r.NoError(err)
		emitCurrentBlocks(r, summaryBuilder, packedBlockBuilder, packed)
	}

	packed, err := policy.Finish()
	r.NoError(err)
	emitCurrentBlocks(r, summaryBuilder, packedBlockBuilder, packed)

	summary := summaryBuilder.Summary()

	if summaryFileArg != "" {
		r.NoError(repack.WriteSummary(summaryFileArg, summary))
	}

	raw, err := json.MarshalIndent(summary, "", "  ")
	r.NoError(err)
	fmt.Fprintln(os.Stdout, string(raw))
}

func parsePolicy(name string, constraints repack.Constraints) (repack.Policy, error) {
	switch name {
	case "sequential_fill":
		return repack.NewSequentialFillPolicy(constraints)
	case "conflict_aware":
		return repack.NewConflictAwarePolicy(constraints)
	default:
		return nil, fmt.Errorf("unknown policy %q", name)
	}
}

func emitCurrentBlocks(r *require.Assertions, builder *repack.SummaryBuilder, packedBlockBuilder *repack.PackedBlockBuilder, packed []repack.PackedBlock) {
	for _, block := range packed {
		builder.ObservePackedBlock(block)
		r.NoError(packedBlockBuilder.EmitCurrent())
	}
}
