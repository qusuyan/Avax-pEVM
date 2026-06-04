package microbench

import "github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"

// defaultGasLimit is the genesis block gas limit. Cortina hard-caps the
// actual block gas limit at 15_000_000 regardless of this value.
const defaultGasLimit = 300_000_000

// OperationType selects which contract function each benchmark transaction calls.
type OperationType int

const (
	// ReadOnly calls readSlots(keys): one cold SLOAD per key.
	// Two txs conflict only when they read the same key of the same contract.
	ReadOnly OperationType = iota

	// WriteOnly calls writeSlots(keys, value): one cold SSTORE per key.
	// Two txs conflict only when they write the same key of the same contract.
	WriteOnly OperationType = iota

	// ReadWrite calls hashSlots(keys): one cold SLOAD + KECCAK256 + SSTORE per key.
	// Conflicting txs trigger parallel-executor retries.
	ReadWrite
)

// Config parameterises a single benchmark scenario.
type Config struct {
	// NumContracts is the number of BenchmarkStorage contracts deployed, each
	// by an independent deployer account. Transactions are directed to contracts
	// sampled from a Zipf(ZipfS, NumContracts) distribution: with ZipfS=0 all
	// contracts are equally likely; higher ZipfS concentrates traffic on the
	// lower-indexed contracts, raising the effective conflict rate.
	NumContracts int

	// ZipfS is the Zipf-Mandelbrot exponent for contract access.
	//   0.0  → uniform (equal probability for all contracts)
	//   0.5  → mild skew toward lower-indexed contracts
	//   1.0+ → heavy skew; contract 0 gets proportionally more traffic
	ZipfS float64

	// NumKeys is the size of the key space within each contract.
	// Benchmark txs draw KeysPerTx keys uniformly from [0, NumKeys).
	// Larger NumKeys reduces intra-contract collision probability.
	NumKeys int

	// KeysPerTx is the number of distinct storage keys each transaction
	// accesses within its chosen contract.
	KeysPerTx int

	// HashRounds is the number of KECCAK256 rounds the ReadWrite (hashSlots)
	// operation applies to each key's value before writing it back. It tunes
	// per-key CPU cost independently of state access / conflict surface; 0 or 1
	// reproduces the original single-hash behavior. Ignored for ReadOnly and
	// WriteOnly.
	HashRounds int

	// TxsPerBlock is the number of transactions per benchmark block.
	// TxsPerBlock distinct sender accounts are funded; each sender submits
	// exactly one transaction per block (nonce = benchmark-block index).
	TxsPerBlock int

	// NumBlocks is the number of benchmark blocks executed per iteration
	// (excluding the deploy block). For SchemeFirewood this is clamped to 1
	// at setup time because Firewood only retains the latest committed state.
	NumBlocks int

	// Operation selects the contract function called by each transaction.
	Operation OperationType

	// NumWorkers is the number of parallel execution workers (0 = serial).
	NumWorkers int

	// ExecutorType selects the executor implementation used when NumWorkers > 0.
	// If empty, benchmarks default to the existing OCC executor.
	ExecutorType string

	// TxnStateType selects the type of speculative txn state used by parallel executors.
	TxnStateType string

	// StateScheme selects the trie storage backend. "" or SchemeHashDB uses
	// the default Merkle-Patricia trie; SchemeFirewood uses Firewood.
	StateScheme string

	// ChainDataDir is the filesystem directory for Firewood state. If empty
	// when StateScheme == SchemeFirewood, NewSetup uses b.TempDir().
	ChainDataDir string

	// GasLimit is the genesis block gas limit. 0 defaults to defaultGasLimit.
	// Note: Cortina hard-caps the actual block gas limit at 15_000_000.
	GasLimit uint64
}

func (c Config) gasLimit() uint64 {
	if c.GasLimit == 0 {
		return defaultGasLimit
	}
	return c.GasLimit
}

func (c Config) executorType() string {
	if c.NumWorkers == 0 {
		return blockexecutor.ExecutorTypeSequential
	}
	if c.ExecutorType == "" {
		return blockexecutor.ExecutorTypeSequentialValidate
	}
	return c.ExecutorType
}
