package microbench

import (
	"fmt"
	"math/rand/v2"
	"os"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/consensus/dummy"
	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/extstate"
	cparams "github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/customtypes"
	"github.com/ava-labs/avalanchego/vms/evm/sync/customrawdb"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/log"
)

// TestMain registers all libevm/coreth extras before any test or benchmark runs.
// Keep in sync with graft/coreth/core/main_test.go.
func TestMain(m *testing.M) {
	core.RegisterExtras()
	customtypes.Register()
	extstate.RegisterExtras()
	cparams.RegisterExtras()

	log.SetDefault(log.NewLogger(log.NewTerminalHandlerWithLevel(
		os.Stderr, log.LevelCrit, true,
	)))

	os.Exit(m.Run())
}

// BenchmarkParallelEVM measures parallel vs serial EVM execution across a
// matrix of conflict scenarios. Each b.N iteration creates a fresh chain,
// inserts the deploy block (outside the timer), then inserts NumBlocks
// benchmark blocks (inside the timer), so deployment overhead is excluded.
//
// Sub-benchmark naming:
//
//	BenchmarkParallelEVM/{executor}/op_{op}/contracts_{c}/zipf_{z}/keys_{k}/keyspertx_{kpt}
//
// Sweep axes:
//   - executor:     serial, parallel_w2, parallel_w4, parallel_w8
//   - operation:    write (WriteOnly), rw (ReadWrite)
//   - numContracts: 1, 5, 20  (1=max conflict: all txs share one contract)
//   - zipfS:        0.0, 1.0  (0=uniform; 1=skew toward contract 0)
//   - numKeys:      1, 10     (keys available per contract)
//   - keysPerTx:    1, 5      (keys accessed per transaction)
//
// Fixed: TxsPerBlock=20, NumBlocks=5.
func BenchmarkParallelEVM(b *testing.B) {
	type executorCase struct {
		name    string
		workers int // 0 = serial
	}
	executors := []executorCase{
		{"serial", 0},
		{"parallel_w1", 1},
		{"parallel_w2", 2},
		{"parallel_w4", 4},
		{"parallel_w8", 8},
	}

	type opCase struct {
		name string
		op   OperationType
	}
	operations := []opCase{
		{"write", WriteOnly},
		{"rw", ReadWrite},
	}

	numContractsVals := []int{1000}
	zipfSVals := []float64{0.0, 1.0}
	numKeysVals := []int{1, 10, 100, 1000}
	keysPerTxVals := []int{1, 5}
	txPerBlock := []int{20, 60, 100}

	for _, op := range operations {
		for _, nc := range numContractsVals {
			for _, zs := range zipfSVals {
				for _, nk := range numKeysVals {
					for _, kpt := range keysPerTxVals {
						if kpt < nk {
							continue
						}
						for _, tpb := range txPerBlock {
							// Skip configurations where keysPerTx > numKeys (no conflict
							// spread possible; sampleKeys returns all keys anyway but the
							// scenario is redundant).
							if kpt > nk {
								continue
							}
							baseCfg := Config{
								NumContracts: nc,
								ZipfS:        zs,
								NumKeys:      nk,
								KeysPerTx:    kpt,
								TxsPerBlock:  tpb,
								NumBlocks:    100,
								Operation:    op.op,
								GasLimit:     defaultGasLimit,
								StateScheme:  customrawdb.FirewoodScheme,
							}
							scenarioName := fmt.Sprintf("op_%s/zipf_%.1f/keys_%d/keyspertx_%d/txperblock_%d",
								op.name, zs, nk, kpt, tpb)

							for _, exec := range executors {
								exec := exec
								cfg := baseCfg
								cfg.NumWorkers = exec.workers

								b.Run(exec.name+"/"+scenarioName, func(b *testing.B) {
									runBenchmark(b, cfg)
								})
							}
						}
					}
				}
			}
		}
	}
}

// runBenchmark is the inner loop for a single named scenario.
func runBenchmark(b *testing.B, cfg Config) {
	b.Helper()

	// Fixed seed for reproducibility across runs and executor types.
	rng := rand.New(rand.NewPCG(42, 0))
	setup := NewSetup(b, cfg, rng)

	vmCfg := buildVMConfig(cfg)

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		b.StopTimer()

		db := rawdb.NewMemoryDatabase()
		chain, err := core.NewBlockChain(
			db, setup.NewCacheConfig(i), setup.Gspec,
			dummy.NewCoinbaseFaker(), vmCfg, common.Hash{}, false,
		)
		if err != nil {
			b.Fatalf("NewBlockChain iter %d: %v", i, err)
		}

		// Insert deploy block outside the timer; this commits contract state.
		if _, err := chain.InsertChain(setup.DeployBlocks); err != nil {
			chain.Stop()
			b.Fatalf("InsertChain deploy iter %d: %v", i, err)
		}

		core.ClearStats()
		b.StartTimer()

		// Insert all benchmark blocks; this is the measured work.
		if _, err := chain.InsertChain(setup.BenchmarkBlocks); err != nil {
			b.StopTimer()
			chain.Stop()
			b.Fatalf("InsertChain benchmark iter %d: %v", i, err)
		}

		b.StopTimer()
		core.ReportStats()
		chain.Stop()
	}
}

// buildVMConfig returns the vm.Config for the given executor selection.
func buildVMConfig(cfg Config) vm.Config {
	if cfg.NumWorkers == 0 {
		return vm.Config{} // default serial executor
	}
	return vm.Config{
		ParallelExecutionType:    "sequential-validate",
		ParallelExecutionWorkers: cfg.NumWorkers,
	}
}
