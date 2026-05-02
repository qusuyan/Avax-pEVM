package microbench

import (
	"crypto/ecdsa"
	"math/big"
	"math/rand/v2"
	"os"
	"strings"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/consensus/dummy"
	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	cparams "github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/upgrade/ap3"
	"github.com/ava-labs/avalanchego/tests/microbench/contracts"
	"github.com/ava-labs/avalanchego/tests/repack"
	"github.com/ava-labs/avalanchego/vms/evm/sync/customrawdb"
	"github.com/ava-labs/libevm/accounts/abi"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/crypto"
)

const repackE2ETxGasLimit = 1_000_000

type repackE2EConfig struct {
	NumContracts int
	ZipfS        float64
	NumKeys      int
	KeysPerTx    int
	NumTxns      int
	Operation    OperationType
	NumWorkers   int
	ExecutorType string
	TxnStateType string
	StateScheme  string
	GasLimit     uint64
}

func (c repackE2EConfig) gasLimit() uint64 {
	if c.GasLimit == 0 {
		return defaultGasLimit
	}
	return c.GasLimit
}

func BenchmarkRepackEndToEndMicrobench(b *testing.B) {
	scenarios := []struct {
		name string
		cfg  repackE2EConfig
	}{
		{
			name: "serial/numtxns_20000/gas_300000000/read",
			cfg: repackE2EConfig{
				NumContracts: 10000,
				ZipfS:        0,
				NumKeys:      1,
				KeysPerTx:    5,
				NumTxns:      20_000,
				Operation:    ReadOnly,
				StateScheme:  customrawdb.FirewoodScheme,
				GasLimit:     defaultGasLimit,
			},
		},
		{
			name: "deterministic-mvcc_w4_delta/numtxns_20000/gas_300000000/read",
			cfg: repackE2EConfig{
				NumContracts: 10000,
				ZipfS:        0,
				NumKeys:      1,
				KeysPerTx:    5,
				NumTxns:      20_000,
				Operation:    ReadOnly,
				NumWorkers:   4,
				ExecutorType: blockexecutor.ExecutorTypeDeterministicMVCC,
				TxnStateType: parallel.TxnStateTypeDelta,
				StateScheme:  customrawdb.FirewoodScheme,
				GasLimit:     defaultGasLimit,
			},
		},
		{
			name: "block-stm_w4_base/numtxns_20000/gas_300000000/read",
			cfg: repackE2EConfig{
				NumContracts: 10000,
				ZipfS:        0,
				NumKeys:      1,
				KeysPerTx:    5,
				NumTxns:      20_000,
				Operation:    ReadOnly,
				NumWorkers:   4,
				ExecutorType: blockexecutor.ExecutorTypeBlockSTM,
				TxnStateType: parallel.TxnStateTypeBase,
				StateScheme:  customrawdb.FirewoodScheme,
				GasLimit:     defaultGasLimit,
			},
		},
		{
			name: "block-stm_w4_base/numtxns_20000/gas_300000000/write",
			cfg: repackE2EConfig{
				NumContracts: 10000,
				ZipfS:        0,
				NumKeys:      1,
				KeysPerTx:    5,
				NumTxns:      20_000,
				Operation:    WriteOnly,
				NumWorkers:   4,
				ExecutorType: blockexecutor.ExecutorTypeBlockSTM,
				TxnStateType: parallel.TxnStateTypeBase,
				StateScheme:  customrawdb.FirewoodScheme,
				GasLimit:     defaultGasLimit,
			},
		},
		{
			name: "block-stm_w4_delta/numtxns_20000/gas_300000000/read",
			cfg: repackE2EConfig{
				NumContracts: 10000,
				ZipfS:        0,
				NumKeys:      1,
				KeysPerTx:    5,
				NumTxns:      20_000,
				Operation:    ReadOnly,
				NumWorkers:   4,
				ExecutorType: blockexecutor.ExecutorTypeBlockSTM,
				TxnStateType: parallel.TxnStateTypeDelta,
				StateScheme:  customrawdb.FirewoodScheme,
				GasLimit:     defaultGasLimit,
			},
		},
		{
			name: "block-stm_w4_delta/numtxns_20000/gas_300000000/write",
			cfg: repackE2EConfig{
				NumContracts: 10000,
				ZipfS:        0,
				NumKeys:      1,
				KeysPerTx:    5,
				NumTxns:      20_000,
				Operation:    WriteOnly,
				NumWorkers:   4,
				ExecutorType: blockexecutor.ExecutorTypeBlockSTM,
				TxnStateType: parallel.TxnStateTypeDelta,
				StateScheme:  customrawdb.FirewoodScheme,
				GasLimit:     defaultGasLimit,
			},
		},
	}

	for _, scenario := range scenarios {
		scenario := scenario
		b.Run(scenario.name, func(b *testing.B) {
			runRepackE2EBenchmark(b, scenario.cfg)
		})
	}
}

func runRepackE2EBenchmark(b *testing.B, cfg repackE2EConfig) {
	b.Helper()

	setup := newRepackE2ESetup(b, cfg, rand.New(rand.NewPCG(42, 0)))
	vmCfg := buildVMConfig(Config{
		NumWorkers:   cfg.NumWorkers,
		ExecutorType: cfg.ExecutorType,
		TxnStateType: cfg.TxnStateType,
	})

	b.StopTimer()
	b.ResetTimer()

	totalBenchmarkTxs := countRepackE2ETransactions(setup.BenchmarkBlocks)
	for i := 0; i < b.N; i++ {
		chainDataDir := setup.ChainDataDir(i)
		chain, err := core.NewBlockChain(
			rawdb.NewMemoryDatabase(), setup.NewCacheConfig(i), setup.Gspec,
			dummy.NewCoinbaseFaker(), vmCfg, common.Hash{}, false,
		)
		if err != nil {
			b.Fatalf("NewBlockChain iter %d: %v", i, err)
		}
		if _, err := chain.InsertChain(setup.DeployBlocks); err != nil {
			chain.Stop()
			b.Fatalf("InsertChain deploy iter %d: %v", i, err)
		}

		core.ClearStats()
		b.StartTimer()
		if _, err := chain.InsertChain(setup.BenchmarkBlocks); err != nil {
			b.StopTimer()
			chain.Stop()
			b.Fatalf("InsertChain benchmark iter %d: %v", i, err)
		}
		b.StopTimer()

		execTime, validationTime, commitTime, reexec, firstExecutionTime, reexecutionTime, reexecutionFirstExecTime, firstExecutionFinishTime, parallelReaderTime, readSetValidationTime, writeSetCommitTime, firstExecutionGasRatio, readSetValidationGasRatio, reexecutionGasRatio, writeSetCommitGasRatio := core.ReportStats()
		b.ReportMetric(float64(execTime)/1e6, "execTimeMs")
		b.ReportMetric(float64(validationTime)/1e6, "validationTimeMs")
		b.ReportMetric(float64(commitTime)/1e6, "commitTimeMs")
		b.ReportMetric(float64(reexec), "reexec")
		if totalBenchmarkTxs > 0 {
			totalTxs := float64(totalBenchmarkTxs)
			b.ReportMetric(float64(firstExecutionTime)/totalTxs/1e6, "firstExecTimeMs")
			b.ReportMetric(float64(readSetValidationTime)/totalTxs/1e6, "readSetValidationTimeMs")
			b.ReportMetric(float64(writeSetCommitTime)/totalTxs/1e6, "writeSetCommitTimeMs")
			b.ReportMetric(float64(parallelReaderTime)/totalTxs/1e6, "parallelReaderTimeMs")
			b.ReportMetric(firstExecutionGasRatio/totalTxs, "firstExecutionGasRatio")
			b.ReportMetric(readSetValidationGasRatio/totalTxs, "readSetValidationGasRatio")
			b.ReportMetric(writeSetCommitGasRatio/totalTxs, "writeSetCommitGasRatio")
		}
		if reexec > 0 {
			b.ReportMetric(float64(reexecutionTime)/float64(reexec)/1e6, "reexecTimeMs")
			b.ReportMetric(float64(reexecutionFirstExecTime)/float64(reexec)/1e6, "reexecFirstExecTimeMs")
			b.ReportMetric(float64(firstExecutionFinishTime)/float64(reexec)/1e6, "firstExecFinishTimeMs")
			b.ReportMetric(reexecutionGasRatio/float64(reexec), "reexecutionGasRatio")
		}
		chain.Stop()
		if chainDataDir != "" {
			if err := os.RemoveAll(chainDataDir); err != nil {
				b.Fatalf("RemoveAll chain data dir iter %d: %v", i, err)
			}
		}
	}
}

func newRepackE2ESetup(tb testing.TB, cfg repackE2EConfig, rng *rand.Rand) *Setup {
	tb.Helper()
	if cfg.NumContracts <= 0 {
		tb.Fatalf("NumContracts must be positive, got %d", cfg.NumContracts)
	}
	if cfg.NumTxns <= 0 {
		tb.Fatalf("NumTxns must be positive, got %d", cfg.NumTxns)
	}

	numAllKeys := cfg.NumContracts + cfg.NumTxns
	keys := make([]*ecdsa.PrivateKey, numAllKeys)
	for i := range keys {
		var err error
		keys[i], err = crypto.GenerateKey()
		if err != nil {
			tb.Fatalf("generate key %d: %v", i, err)
		}
	}
	deployerKeys := keys[:cfg.NumContracts]
	senderKeys := keys[cfg.NumContracts:]

	contractAddrs := make([]common.Address, cfg.NumContracts)
	for i, dk := range deployerKeys {
		contractAddrs[i] = crypto.CreateAddress(crypto.PubkeyToAddress(dk.PublicKey), 0)
	}

	alloc := make(types.GenesisAlloc, numAllKeys)
	funds := new(big.Int).Mul(big.NewInt(1000), big.NewInt(cparams.Ether))
	for _, k := range keys {
		alloc[crypto.PubkeyToAddress(k.PublicKey)] = types.Account{Balance: new(big.Int).Set(funds)}
	}

	gspec := &core.Genesis{
		Config:   cparams.TestChainConfig,
		Alloc:    alloc,
		GasLimit: cfg.gasLimit(),
		BaseFee:  big.NewInt(ap3.InitialBaseFee),
	}
	parsedABI, err := abi.JSON(strings.NewReader(contracts.BenchmarkStorageMetaData.ABI))
	if err != nil {
		tb.Fatalf("parse ABI: %v", err)
	}

	engine := dummy.NewCoinbaseFaker()
	signer := types.LatestSigner(gspec.Config)
	gasPrice := new(big.Int).Mul(big.NewInt(1000), big.NewInt(ap3.InitialBaseFee))
	bytecode := common.FromHex(contracts.BenchmarkStorageMetaData.Bin)
	callCfg := Config{Operation: cfg.Operation}

	contractSampler := newZipfSampler(cfg.ZipfS, cfg.NumContracts)
	contractPlan := make([]int, cfg.NumTxns)
	keyPlan := make([][]int, cfg.NumTxns)
	for tx := range contractPlan {
		contractPlan[tx] = contractSampler.sample(rng)
		keyPlan[tx] = sampleKeys(rng, cfg.NumKeys, cfg.KeysPerTx)
	}

	contractDeployPerBlock := 30
	numContractBlocks := (cfg.NumContracts + contractDeployPerBlock - 1) / contractDeployPerBlock
	_, deployBlocks, _, genErr := core.GenerateChainWithGenesis(gspec, engine, numContractBlocks, 60,
		func(blockIdx int, bg *core.BlockGen) {
			for i := 0; i < contractDeployPerBlock && blockIdx*contractDeployPerBlock+i < cfg.NumContracts; i++ {
				contractIdx := blockIdx*contractDeployPerBlock + i
				tx, signErr := types.SignTx(
					types.NewContractCreation(0, common.Big0, 500_000, gasPrice, bytecode),
					signer, deployerKeys[contractIdx],
				)
				if signErr != nil {
					panic(signErr)
				}
				bg.AddTx(tx)
			}
		},
	)
	if genErr != nil {
		tb.Fatalf("GenerateChainWithGenesis: %v", genErr)
	}

	setupChain, err := core.NewBlockChain(rawdb.NewMemoryDatabase(), core.DefaultCacheConfig, gspec, engine, vm.Config{}, common.Hash{}, false)
	if err != nil {
		tb.Fatalf("NewBlockChain for repack setup: %v", err)
	}
	defer setupChain.Stop()
	if len(deployBlocks) > 0 {
		if _, err := setupChain.InsertChain(deployBlocks); err != nil {
			tb.Fatalf("InsertChain deploy during repack setup: %v", err)
		}
		for _, block := range deployBlocks {
			if err := setupChain.Accept(block); err != nil {
				tb.Fatalf("accept deploy block %d during repack setup: %v", block.NumberU64(), err)
			}
		}
	}

	parent := gspec.ToBlock()
	if len(deployBlocks) > 0 {
		parent = deployBlocks[len(deployBlocks)-1]
	}
	policy, err := newRepackE2EPolicy(cfg)
	if err != nil {
		tb.Fatalf("new repack e2e policy: %v", err)
	}
	txnBatchBuilder, err := repack.NewChainTxnBatchBuilder(
		gspec.Config,
		setupChain,
		parent,
		engine,
		policy,
		1,
		nil,
	)
	if err != nil {
		tb.Fatalf("new chain txn batch builder: %v", err)
	}
	defer func() {
		if err := txnBatchBuilder.Close(); err != nil {
			tb.Fatalf("close chain txn batch builder: %v", err)
		}
	}()

	var benchmarkBlocks []*types.Block
	for txIdx := 0; txIdx < cfg.NumTxns; txIdx++ {
		calldata, err := packCalldata(parsedABI, callCfg, keyPlan[txIdx])
		if err != nil {
			tb.Fatalf("pack calldata tx %d: %v", txIdx, err)
		}
		tx, err := types.SignTx(
			types.NewTransaction(
				0, contractAddrs[contractPlan[txIdx]], common.Big1,
				repackE2ETxGasLimit, gasPrice, calldata,
			),
			signer, senderKeys[txIdx],
		)
		if err != nil {
			tb.Fatalf("sign benchmark tx %d: %v", txIdx, err)
		}
		emitted, err := txnBatchBuilder.ProcessTx(tx, 0, uint64(txIdx))
		if err != nil {
			tb.Fatalf("repack benchmark tx %d: %v", txIdx, err)
		}
		for _, block := range emitted {
			benchmarkBlocks = append(benchmarkBlocks, block.Block)
		}
	}
	emitted, err := txnBatchBuilder.EndTxnBatch()
	if err != nil {
		tb.Fatalf("end repack benchmark batch: %v", err)
	}
	for _, block := range emitted {
		benchmarkBlocks = append(benchmarkBlocks, block.Block)
	}
	emitted, err = txnBatchBuilder.Finish()
	if err != nil {
		tb.Fatalf("finish txn batch builder: %v", err)
	}
	for _, block := range emitted {
		benchmarkBlocks = append(benchmarkBlocks, block.Block)
	}
	if got, want := countRepackE2ETransactions(benchmarkBlocks), cfg.NumTxns; got != want {
		tb.Fatalf("repacked benchmark tx count mismatch: got %d want %d", got, want)
	}

	return &Setup{
		Gspec:           gspec,
		StateScheme:     cfg.StateScheme,
		TempBase:        tb.TempDir(),
		DeployBlocks:    deployBlocks,
		BenchmarkBlocks: benchmarkBlocks,
	}
}

func newRepackE2EPolicy(cfg repackE2EConfig) (repack.Policy, error) {
	workers := uint64(cfg.NumWorkers)
	if workers == 0 {
		workers = 1
	}
	perWorkerGasLimit := cfg.gasLimit() / workers
	if perWorkerGasLimit == 0 {
		perWorkerGasLimit = cfg.gasLimit()
	}
	return repack.NewConflictAwarePolicy(repack.Constraints{
		Workers:          workers,
		GasLimit:         perWorkerGasLimit,
		LookaheadBatches: 1,
	})
}

func TestRepackE2ESetupBuildsInsertableBlocks(t *testing.T) {
	cfg := smallRepackE2EConfig()
	setup := newRepackE2ESetup(t, cfg, rand.New(rand.NewPCG(1, 2)))

	if got, want := countRepackE2ETransactions(setup.BenchmarkBlocks), cfg.NumTxns; got != want {
		t.Fatalf("unexpected benchmark tx count: got %d want %d", got, want)
	}

	chain, err := core.NewBlockChain(
		rawdb.NewMemoryDatabase(),
		core.DefaultCacheConfig,
		setup.Gspec,
		dummy.NewCoinbaseFaker(),
		vm.Config{},
		common.Hash{},
		false,
	)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	defer chain.Stop()

	if _, err := chain.InsertChain(setup.DeployBlocks); err != nil {
		t.Fatalf("insert deploy blocks: %v", err)
	}
	if _, err := chain.InsertChain(setup.BenchmarkBlocks); err != nil {
		t.Fatalf("insert repacked benchmark blocks: %v", err)
	}
}

func TestRepackE2ESetupUsesOneSenderPerTxn(t *testing.T) {
	cfg := smallRepackE2EConfig()
	setup := newRepackE2ESetup(t, cfg, rand.New(rand.NewPCG(3, 4)))
	signer := types.LatestSigner(setup.Gspec.Config)

	senders := make(map[common.Address]struct{})
	for _, block := range setup.BenchmarkBlocks {
		for _, tx := range block.Transactions() {
			if tx.Nonce() != 0 {
				t.Fatalf("expected benchmark tx nonce 0, got %d", tx.Nonce())
			}
			sender, err := types.Sender(signer, tx)
			if err != nil {
				t.Fatalf("recover sender for %s: %v", tx.Hash(), err)
			}
			if _, exists := senders[sender]; exists {
				t.Fatalf("sender %s appears in more than one benchmark tx", sender)
			}
			senders[sender] = struct{}{}
		}
	}
	if got, want := len(senders), cfg.NumTxns; got != want {
		t.Fatalf("unexpected sender count: got %d want %d", got, want)
	}
}

func smallRepackE2EConfig() repackE2EConfig {
	return repackE2EConfig{
		NumContracts: 2,
		ZipfS:        0,
		NumKeys:      16,
		KeysPerTx:    2,
		NumTxns:      12,
		Operation:    WriteOnly,
		NumWorkers:   2,
		ExecutorType: blockexecutor.ExecutorTypeDeterministicMVCC,
		TxnStateType: parallel.TxnStateTypeDelta,
		GasLimit:     2_000_000,
	}
}

func countRepackE2ETransactions(blocks []*types.Block) int {
	count := 0
	for _, block := range blocks {
		if block != nil {
			count += block.Transactions().Len()
		}
	}
	return count
}
