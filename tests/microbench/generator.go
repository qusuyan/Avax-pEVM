package microbench

import (
	"crypto/ecdsa"
	"fmt"
	"math"
	"math/big"
	"math/rand/v2"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/consensus/dummy"
	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	cparams "github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/upgrade/ap3"
	"github.com/ava-labs/avalanchego/tests/microbench/contracts"
	"github.com/ava-labs/avalanchego/vms/evm/sync/customrawdb"
	"github.com/ava-labs/libevm/accounts/abi"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/crypto"
)

// Setup holds all pre-built state the benchmark loop needs. It is created once
// per benchmark scenario (outside the timer) and reused across b.N iterations.
//
// Notably, Setup does NOT hold a BlockChain: each benchmark iteration creates a
// fresh in-memory chain, inserts the deploy block to prime state, then inserts
// the benchmark blocks (the operation being measured). This ensures each
// iteration starts from the same committed genesis state and avoids permanent
// state accumulation across iterations — which is especially important for
// Firewood, whose flat-state design retains only the latest committed state.
type Setup struct {
	// Gspec is the genesis spec; shared across iterations (read-only after setup).
	Gspec *core.Genesis

	// StateScheme is SchemeHashDB or SchemeFirewood.
	StateScheme string

	// TempBase is the base directory created by b.TempDir() for Firewood
	// per-iteration subdirectories. Empty for HashDB.
	TempBase string

	// DeployBlock deploys all NumContracts BenchmarkStorage contracts.
	// Inserted into each fresh chain before the timer starts.
	DeployBlocks []*types.Block

	// BenchmarkBlocks is the pre-built block sequence to re-execute on every
	// benchmark iteration (inside the timer). Each block contains TxsPerBlock
	// transactions targeting Zipf-sampled contracts and randomly drawn keys.
	BenchmarkBlocks []*types.Block

	// Intra-block parallelism (IBP = tx count / longest RAW dependency chain) of
	// the emitted benchmark blocks, a property of the packing policy. AverageIBP
	// is the per-block mean; AggregateIBP weights by tx count (total txs / total
	// longest-chain); MaxLongestChain is the worst single-block critical path.
	// Computed during packing over the emitted benchmark blocks; the full per-block
	// distribution is streamed to ibp.csv when IBP_CSV_DIR is set (use it for
	// percentiles/tails offline).
	AverageIBP      float64
	AggregateIBP    float64
	MaxLongestChain int

	// Gas- and time-weighted IBP: the same RAW dependency structure, but the
	// "longest chain" maximizes summed scheduler gas / per-tx execution nanos
	// instead of hop count (so the maximizing chain differs from the unweighted
	// one). These expose detail the unweighted IBP hides — e.g. whether the
	// parallelizable txns are the cheap ones. Average* is the per-block mean;
	// Aggregate* weights by block totals (sum of block weights / sum of block
	// critical-path weights).
	AverageIBPGas    float64
	AggregateIBPGas  float64
	AverageIBPTime   float64
	AggregateIBPTime float64

	// Transaction accounting for the steady-state (TTL-drop) feeder, reported as
	// diagnostics. TxnsFed is the total generated/offered; TxnsEmitted is the total
	// placed into the emitted benchmark blocks; TxnsDropped is the exact number of
	// transactions evicted by TTL.
	TxnsFed     int
	TxnsEmitted int
	TxnsDropped int

	// DependencyDAGs holds, per BenchmarkBlocks entry, the read-after-write
	// dependency DAG the repack builder derived for it
	// (repack.EmittedBlock.DependencyDAG), the input of the informed executor;
	// LongestChains the packing policy's RAW chain for the same block
	// (PackedBlock.LongestChain, the DAG's counterpart). Both nil for setups
	// built without the repack builder (NewSetup).
	DependencyDAGs []*blockexecutor.DependencyDAG
	LongestChains  []int
}

// NewSetup builds the genesis spec and pre-generates 1+NumBlocks blocks.
// It does NOT create a BlockChain or call InsertChain; the benchmark loop
// creates a fresh chain and inserts blocks on every iteration.
// rng controls the reproducible random assignment of contracts and keys.
func NewSetup(b *testing.B, cfg Config, rng *rand.Rand) *Setup {
	b.Helper()

	// Key layout:
	//   keys[0..NumContracts-1]                         = deployers
	//   keys[NumContracts..NumContracts+TxsPerBlock-1]  = benchmark senders
	numAllKeys := cfg.NumContracts + cfg.TxsPerBlock
	keys := make([]*ecdsa.PrivateKey, numAllKeys)
	for i := range keys {
		var err error
		keys[i], err = crypto.GenerateKey()
		if err != nil {
			b.Fatalf("generate key %d: %v", i, err)
		}
	}
	deployerKeys := keys[:cfg.NumContracts]
	senderKeys := keys[cfg.NumContracts:]

	// Contract addresses are deterministic: deployer i at nonce 0.
	contractAddrs := make([]common.Address, cfg.NumContracts)
	for i, dk := range deployerKeys {
		contractAddrs[i] = crypto.CreateAddress(crypto.PubkeyToAddress(dk.PublicKey), 0)
	}

	// Fund all accounts.
	alloc := make(types.GenesisAlloc, numAllKeys)
	funds := new(big.Int).Mul(big.NewInt(1000), big.NewInt(cparams.Ether))
	for _, k := range keys {
		addr := crypto.PubkeyToAddress(k.PublicKey)
		alloc[addr] = types.Account{Balance: new(big.Int).Set(funds)}
	}

	gspec := &core.Genesis{
		Config:   cparams.TestChainConfig,
		Alloc:    alloc,
		GasLimit: cfg.gasLimit(),
		BaseFee:  big.NewInt(ap3.InitialBaseFee),
	}

	parsedABI, err := abi.JSON(strings.NewReader(contracts.BenchmarkStorageMetaData.ABI))
	if err != nil {
		b.Fatalf("parse ABI: %v", err)
	}

	engine := dummy.NewCoinbaseFaker()
	signer := types.LatestSigner(gspec.Config)
	gasPrice := big.NewInt(ap3.InitialBaseFee)
	bytecode := common.FromHex(contracts.BenchmarkStorageMetaData.Bin)

	// Build the Zipf sampler for contract selection.
	// Rank k+1 has weight 1/(k+1)^ZipfS; ZipfS=0 gives uniform weights.
	contractSampler := newZipfSampler(cfg.ZipfS, cfg.NumContracts)

	// Pre-compute random contract and key assignments for each tx in each
	// benchmark block. Fixed at setup time → deterministic blocks → reusable
	// across b.N iterations.
	contractPlan := make([][]int, cfg.NumBlocks)
	keyPlan := make([][][]int, cfg.NumBlocks)
	for blk := range contractPlan {
		contractPlan[blk] = make([]int, cfg.TxsPerBlock)
		keyPlan[blk] = make([][]int, cfg.TxsPerBlock)
		for tx := 0; tx < cfg.TxsPerBlock; tx++ {
			contractPlan[blk][tx] = contractSampler.sample(rng)
			keyPlan[blk][tx] = sampleKeys(rng, cfg.NumKeys, cfg.KeysPerTx)
		}
	}

	// Generate 1 deploy block + NumBlocks benchmark blocks.
	// Block layout (blockIdx in the generator callback):
	//   0            → deploy block: one contract creation per deployer
	//   1..NumBlocks → benchmark block bIdx=blockIdx-1
	contractDeployPerBlock := 30
	numContractBlocks := (cfg.NumContracts + contractDeployPerBlock - 1) / contractDeployPerBlock
	_, blocks, _, genErr := core.GenerateChainWithGenesis(gspec, engine, numContractBlocks+cfg.NumBlocks, 60,
		func(blockIdx int, bg *core.BlockGen) {
			if blockIdx < numContractBlocks {
				// Deploy block: each deployer deploys one BenchmarkStorage.
				for i := 0; i < contractDeployPerBlock && blockIdx*contractDeployPerBlock+i < cfg.NumContracts; i++ {
					contractIdx := blockIdx*contractDeployPerBlock + i
					dk := deployerKeys[contractIdx]
					tx, signErr := types.SignTx(
						types.NewContractCreation(0, common.Big0, 500_000, gasPrice, bytecode),
						signer, dk,
					)
					if signErr != nil {
						panic(signErr)
					}
					bg.AddTx(tx)
				}
				return
			}

			// Benchmark block: each sender sends one tx to a Zipf-sampled
			// contract with a randomly drawn set of storage keys.
			bIdx := blockIdx - numContractBlocks
			for txIdx := 0; txIdx < cfg.TxsPerBlock; txIdx++ {
				contractAddr := contractAddrs[contractPlan[bIdx][txIdx]]
				calldata, cdErr := packCalldata(parsedABI, cfg, keyPlan[bIdx][txIdx])
				if cdErr != nil {
					panic(cdErr)
				}
				// Give each remaining tx an equal share of the remaining block
				// gas. This avoids any mismatch between the static estimate and
				// actual EVM consumption (memory expansion, opcode repricing).
				remaining := cfg.TxsPerBlock - txIdx
				perTxGas := bg.Gas() / uint64(remaining)
				// Sender txIdx: nonce = benchmark-block index.
				tx, signErr := types.SignTx(
					types.NewTransaction(
						uint64(bIdx), contractAddr, common.Big1,
						perTxGas, gasPrice, calldata,
					),
					signer, senderKeys[txIdx],
				)
				if signErr != nil {
					panic(signErr)
				}
				bg.AddTx(tx)
			}
		},
	)
	if genErr != nil {
		b.Fatalf("GenerateChainWithGenesis: %v", genErr)
	}

	tempBase := b.TempDir()

	return &Setup{
		Gspec:           gspec,
		StateScheme:     cfg.StateScheme,
		TempBase:        tempBase,
		DeployBlocks:    blocks[:numContractBlocks],
		BenchmarkBlocks: blocks[numContractBlocks:],
	}
}

// NewCacheConfig returns a fresh CacheConfig for a single benchmark iteration.
// For Firewood each iteration gets a unique sub-directory under TempBase so
// that firewood state does not carry over between iterations.
func (s *Setup) NewCacheConfig(iterIdx int) *core.CacheConfig {
	if s.StateScheme != customrawdb.FirewoodScheme {
		return core.DefaultCacheConfig
	}
	cc := core.DefaultCacheConfigWithScheme(customrawdb.FirewoodScheme)
	cc.ChainDataDir = s.ChainDataDir(iterIdx)
	return cc
}

func (s *Setup) ChainDataDir(iterIdx int) string {
	if s.StateScheme != customrawdb.FirewoodScheme {
		return ""
	}
	return s.TempBase + "/" + strconv.Itoa(iterIdx)
}

// zipfSampler samples indices from a Zipf-Mandelbrot distribution over [0, n).
// Rank k (1-indexed) has probability weight 1/k^s. s=0 gives uniform weight.
type zipfSampler struct {
	cdf []float64 // cumulative probabilities, cdf[n-1] == 1.0
}

// newZipfSampler builds the sampler for the given exponent s and size n.
func newZipfSampler(s float64, n int) *zipfSampler {
	cdf := make([]float64, n)

	c := 0.0
	for k := 0; k < n; k++ {
		c += 1 / math.Pow(float64(k+1), s)
		cdf[k] = c
	}

	for k := 0; k < n; k++ {
		cdf[k] /= c
	}

	return &zipfSampler{
		cdf: cdf,
	}
}

// sample draws one index from [0, n) according to the Zipf distribution.
func (z *zipfSampler) sample(rng *rand.Rand) int {
	p := rng.Float64()
	idx := sort.Search(len(z.cdf), func(i int) bool {
		return z.cdf[i] >= p
	})
	return idx
}

// sampleKeys draws count keys uniformly at random from [0, numKeys),
// sampling with replacement.
func sampleKeys(rng *rand.Rand, numKeys, count int) []int {
	keys := make([]int, count)
	for i := range keys {
		keys[i] = rng.IntN(numKeys)
	}
	return keys
}

// packCalldata ABI-encodes the call for the configured operation.
func packCalldata(parsedABI abi.ABI, cfg Config, keyIDs []int) ([]byte, error) {
	bigKeys := make([]*big.Int, len(keyIDs))
	for i, k := range keyIDs {
		bigKeys[i] = big.NewInt(int64(k))
	}
	switch cfg.Operation {
	case ReadOnly:
		return parsedABI.Pack("readSlots", bigKeys)
	case WriteOnly: // WriteOnly
		return parsedABI.Pack("writeSlots", bigKeys, big.NewInt(1))
	case ReadWrite:
		rounds := cfg.HashRounds
		if rounds < 1 {
			rounds = 1
		}
		return parsedABI.Pack("hashSlots", bigKeys, big.NewInt(int64(rounds)))
	default:
		return nil, fmt.Errorf("invalid operation type: %d", cfg.Operation)
	}
}
