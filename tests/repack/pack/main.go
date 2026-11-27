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
	workersArg          uint64
	gasLimitArg         uint64
	lookaheadBatchesArg uint
	emissionArg         string
	repackedBlockDirArg string
	// configJSONArg       string
	summaryFileArg   string
	ibpFileArg       string
	txLogFileArg     string
	candidateDumpArg string
	fillerControlArg string
	fillerPArg       float64
	fillerSeedArg    uint64
	emitDAGArg       bool
)

func init() {
	flag.StringVar(&blockDirArg, "block-dir", "", "LevelDB directory containing height-keyed block bytes.")
	flag.StringVar(&currentStateDirArg, "current-state-dir", "", "Directory containing the VM state snapshot (db and chain-data-dir).")
	flag.Uint64Var(&endBlockArg, "end-block", 1, "End block height to read (inclusive).")
	flag.IntVar(&chanSizeArg, "chan-size", 100, "Buffer size for the block stream.")
	flag.StringVar(&policyArg, "policy", "sequential_fill", "Packing policy to use: sequential_fill, conflict_aware, cw_baseline, cross_worker, ... (see registry.go).")
	flag.Uint64Var(&workersArg, "workers", 1, "Number of worker queues available to the packer.")
	flag.Uint64Var(&gasLimitArg, "gas-limit", 0, "Gas limit used by the packer.")
	flag.UintVar(&lookaheadBatchesArg, "lookahead-batches", 1, "Maximum number of source blocks a transaction may wait before the builder seals it into a block (with -emission maxage-all, 1 = seal every source block).")
	flag.StringVar(&emissionArg, "emission", "maxage", "Boundary emission strategy: maxage (force-emit only deferred transactions that have waited -lookahead-batches source blocks; the open block itself never ages), maxage-all (open-block transactions age too), or lookahead (the original barrier: force-drain everything every -lookahead-batches source blocks).")
	flag.StringVar(&repackedBlockDirArg, "repacked-block-dir", "", "Optional LevelDB directory to write emitted repacked blocks.")
	// flag.StringVar(&configJSONArg, "config", `{}`, "JSON VM config passed to the C-Chain VM.")
	flag.StringVar(&summaryFileArg, "summary-file", "", "Optional path to write the packing summary JSON.")
	flag.StringVar(&ibpFileArg, "ibp-file", "", "Optional path to write the per-block intra-block-parallelism (IBP) distribution as CSV.")
	flag.StringVar(&txLogFileArg, "txlog-file", "", "Optional path to write the per-transaction placement log as CSV: source block and index, the block under construction on arrival, scheduler gas, the emitted block, worker and start-gas position, and the deferred part of the scheduler gas (one row per transaction; large).")
	flag.StringVar(&candidateDumpArg, "candidate-dump", "", "Optional path to write the captured candidate stream for offline policy replay.")
	flag.StringVar(&fillerControlArg, "filler-control", "ratio", "What -filler-p limits: ratio (the filler supply as a multiple of the stream: whole passes over the range while a whole unit of p remains and a last pass thinned to the fraction; declined fillers consume supply) or count (a cap on placed fillers: the range is cycled as often as needed; declines do not consume the cap).")
	flag.Float64Var(&fillerPArg, "filler-p", 0, "Filler parameter p, read per -filler-control; replicas of the run's own input transactions are offered to force-emitted blocks (0 = no fillers; count control needs an integer). Cannot be combined with -candidate-dump.")
	flag.Uint64Var(&fillerSeedArg, "filler-seed", 1, "Seed for the filler source's draws (only fractional p under ratio control draws).")
	flag.BoolVar(&emitDAGArg, "emit-dag", false, "Also derive each emitted block's read-after-write dependency DAG from the packed transactions' access sets, store it next to the block in -repacked-block-dir (for the informed executor), and add its figures to the summary and ibp.csv. Off by default: without it every output is unchanged.")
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
	emissionMode, err := repack.ParseEmissionMode(emissionArg)
	r.NoError(err)
	fillerControl, err := repack.ParseFillerControl(fillerControlArg)
	r.NoError(err)
	r.NoError(repack.ValidateFillerP(fillerControl, fillerPArg))
	if fillerPArg > 0 && candidateDumpArg != "" {
		// Fillers change the live state, so later stream transactions would be
		// captured against filler-modified state, and an offline replay of that
		// capture would be validated against a summary that includes fillers.
		r.FailNow("-filler-p cannot be combined with -candidate-dump")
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
	parentId, err := vm.LastAccepted(ctx)
	r.NoError(err)
	parentBlock, err := vm.GetBlock(ctx, parentId)
	r.NoError(err)
	startBlock := uint64(1)
	if parentBlock != nil {
		startBlock = parentBlock.Height() + 1
	}

	constraints, err := repack.NormalizeConstraints(repack.Constraints{
		Workers:          workersArg,
		GasLimit:         gasLimitArg,
		LookaheadBatches: lookaheadBatchesArg,
	})
	r.NoError(err)
	policy, err := parsePolicy(policyArg, constraints)
	r.NoError(err)

	var writer repack.BlockWriter
	if repackedBlockDirArg != "" {
		levelDBWriter, err := repack.NewLevelDBBlockWriter(repackedBlockDirArg)
		r.NoError(err)
		writer = levelDBWriter
	}
	parentNumber := startBlock - 1
	parent := evm.BlockChain().GetBlockByNumber(parentNumber)
	r.NotNil(parent, "missing parent block %d for repacked output", parentNumber)

	txnBatchBuilder, err := repack.NewChainTxnBatchBuilder(
		evm.BlockChain().Config(),
		evm.BlockChain(),
		parent,
		evm.BlockChain().Engine(),
		policy,
		constraints.LookaheadBatches,
		&repack.BuildOptions{
			BlockWriter: writer,
		},
	)
	r.NoError(err)
	defer func() {
		r.NoError(txnBatchBuilder.Close())
	}()
	r.NoError(txnBatchBuilder.SetEmissionMode(emissionMode))
	txnBatchBuilder.SetEmitDependencyDAG(emitDAGArg)

	// The filler source walks the same block range as the stream below, from
	// its own read-only opens of the block directory, one per pass. The source
	// cannot return errors through FillerSource, so it is polled after every
	// source batch and after Finish; the height at which it runs dry is
	// recorded here, since the source sees no heights.
	var (
		fillerSource      *repack.ReplicaFillerSource
		fillerExhaustedAt repack.FillerExhaustionTracker
	)
	if fillerPArg > 0 {
		signer := types.LatestSigner(evm.BlockChain().Config())
		reader := func() (<-chan repack.DecodedBlockResult, error) {
			return repack.CreateDecodedBlockChanFromLevelDB(tc, blockDirArg, startBlock, endBlockArg, chanSizeArg)
		}
		fillerSource, err = repack.NewReplicaFillerSource(reader, signer, fillerControl, fillerPArg, fillerSeedArg)
		r.NoError(err)
		txnBatchBuilder.SetFillerSource(fillerSource)
		log.Info("Attached replica filler source", "control", fillerControl, "p", fillerPArg, "seed", fillerSeedArg)
	}

	var captureWriter *repack.CaptureWriter
	if candidateDumpArg != "" {
		captureWriter, err = repack.NewCaptureWriter(candidateDumpArg)
		r.NoError(err)
		txnBatchBuilder.SetCapture(captureWriter)
		defer func() {
			r.NoError(captureWriter.Close())
		}()
	}

	log.Info("Packing blocks", "start", startBlock, "end", endBlockArg)

	blockChan, err := reexecute.CreateBlockChanFromLevelDB(tc, blockDirArg, startBlock, endBlockArg, chanSizeArg)
	r.NoError(err)

	summaryBuilder := repack.NewSummaryBuilder(policy.Name(), constraints)
	if emitDAGArg {
		summaryBuilder.EnableDependencyDAG()
	}
	// Stream per-block IBP records out as blocks are emitted, rather than
	// buffering the whole distribution and writing it at the end.
	if ibpFileArg != "" {
		ibpWriter, err := repack.NewIBPCSVWriterWithOptions(ibpFileArg, repack.IBPCSVOptions{DependencyDAG: emitDAGArg})
		r.NoError(err)
		defer func() { r.NoError(ibpWriter.Close()) }()
		summaryBuilder.SetIBPWriter(ibpWriter)
	}
	// Likewise stream per-transaction placements out as blocks are emitted.
	if txLogFileArg != "" {
		txLogWriter, err := repack.NewTxLogCSVWriter(txLogFileArg)
		r.NoError(err)
		defer func() { r.NoError(txLogWriter.Close()) }()
		summaryBuilder.SetTxLogWriter(txLogWriter)
	}
	for result := range blockChan {
		r.NoError(result.Err)
		block := new(types.Block)
		err = rlp.DecodeBytes(result.BlockBytes, block)
		r.NoError(err, "parse block %d", result.Height)
		summaryBuilder.ObserveSourceBlock(len(block.Transactions()), block.GasUsed())
		if captureWriter != nil {
			r.NoError(captureWriter.WriteBatchHeader(result.Height, len(block.Transactions()), block.GasUsed()))
		}

		if result.Height%1000 == 0 {
			log.Info("Processing block", "height", result.Height)
		}

		for i, tx := range block.Transactions() {
			emittedBlocks, err := txnBatchBuilder.ProcessTx(tx, block.NumberU64(), i)
			r.NoError(err)
			for _, emitted := range emittedBlocks {
				r.NoError(summaryBuilder.ObserveEmittedBlockWithDAG(*emitted.Packed, emitted.Block, emitted.Forced, emitted.DependencyDAG))
			}
		}
		emittedBlocks, err := txnBatchBuilder.EndTxnBatch(result.Height)
		r.NoError(err)
		for _, emitted := range emittedBlocks {
			r.NoError(summaryBuilder.ObserveEmittedBlockWithDAG(*emitted.Packed, emitted.Block, emitted.Forced, emitted.DependencyDAG))
		}
		if fillerSource != nil {
			r.NoError(fillerSource.Err())
			fillerExhaustedAt.Observe(fillerSource.Exhausted(), result.Height)
		}
	}

	emittedBlocks, err := txnBatchBuilder.Finish()
	r.NoError(err)
	for _, emitted := range emittedBlocks {
		r.NoError(summaryBuilder.ObserveEmittedBlockWithDAG(*emitted.Packed, emitted.Block, emitted.Forced, emitted.DependencyDAG))
	}
	if fillerSource != nil {
		r.NoError(fillerSource.Err())
		fillerExhaustedAt.Observe(fillerSource.Exhausted(), endBlockArg+1)
		stats := fillerSource.Stats()
		stats.ExhaustedAtSourceHeight = fillerExhaustedAt.Height()
		summaryBuilder.SetFillerSourceStats(stats)
	}

	summary := summaryBuilder.Summary()
	if fillerSource != nil {
		log.Info("Filler summary",
			"txs", summary.PackedFillerTxCount, "gasUsed", summary.PackedFillerGasUsed,
			"totalGasUsed", summary.PackedTotalGasUsed, "schedulerGas", summary.PackedFillerGas,
			"passes", summary.FillerPasses,
			"offered", summary.FillerSource.Offered, "declined", summary.FillerSource.Declined,
			"exhausted", summary.FillerSource.Exhausted)
	}

	if summaryFileArg != "" {
		r.NoError(repack.WriteSummary(summaryFileArg, summary))
	}

	raw, err := json.MarshalIndent(summary, "", "  ")
	r.NoError(err)
	fmt.Fprintln(os.Stdout, string(raw))
}

func parsePolicy(name string, constraints repack.Constraints) (repack.Policy, error) {
	return repack.NewPolicyByName(name, constraints)
}
