package microbench

import (
	"crypto/ecdsa"
	"math/big"
	"strings"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/consensus/dummy"
	"github.com/ava-labs/avalanchego/graft/coreth/core"
	cparams "github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm/upgrade/ap3"
	"github.com/ava-labs/avalanchego/tests/microbench/contracts"
	"github.com/ava-labs/libevm/accounts/abi"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/crypto"
)

// maxRepackGasLimitOverhead bounds how loose the derived cap may be relative to
// the real gas. It guards against silently regressing to an over-padded limit
// (which would waste per-worker admission budget); see repackTxGasLimit.
const maxRepackGasLimitOverhead = 1.08

// TestRepackTxGasLimitReservesEnoughGas validates that repackTxGasLimit reserves
// enough gas for every BenchmarkStorage operation across a wide range of
// keys-per-tx. Each transaction is funded with exactly the derived limit and
// executed against a real chain: if the limit under-reserved, the call would
// run out of gas and the receipt status would be Failed, so asserting success
// is a direct end-to-end check that the limit is sufficient. As a secondary
// guard it also confirms the limit stays tight (<= maxRepackGasLimitOverhead x
// the gas actually consumed). Run with -v to see the table.
//
// Slot IDs are distinct and start at 256, so every access is cold (the
// worst-case storage cost, ignoring repeat-key warm savings) and every key is a
// 2-byte calldata value (the worst-case calldata cost for NumKeys <= 65536).
func TestRepackTxGasLimitReservesEnoughGas(t *testing.T) {
	parsedABI, err := abi.JSON(strings.NewReader(contracts.BenchmarkStorageMetaData.ABI))
	if err != nil {
		t.Fatalf("parse ABI: %v", err)
	}

	ops := []OperationType{ReadOnly, WriteOnly, ReadWrite}
	keyCounts := []int{1, 2, 3, 4, 5, 10, 20, 50, 100, 200, 500, 1000}

	type job struct {
		op       OperationType
		keys     int
		rounds   int
		slotBase int
	}
	// hashRounds only affects ReadWrite (hashSlots); sweep it there to validate
	// the per-extra-round gas term, fix it at 1 for the other ops.
	roundsFor := func(op OperationType) []int {
		if op == ReadWrite {
			return []int{1, 50, 200}
		}
		return []int{1}
	}
	var jobs []job
	slotBase := 256
	for _, op := range ops {
		for _, rounds := range roundsFor(op) {
			for _, kc := range keyCounts {
				jobs = append(jobs, job{op, kc, rounds, slotBase})
				slotBase += kc // disjoint ranges keep every access cold
			}
		}
	}

	deployerKey, err := crypto.GenerateKey()
	if err != nil {
		t.Fatalf("gen deployer key: %v", err)
	}
	senderKeys := make([]*ecdsa.PrivateKey, len(jobs))
	for i := range senderKeys {
		if senderKeys[i], err = crypto.GenerateKey(); err != nil {
			t.Fatalf("gen sender key %d: %v", i, err)
		}
	}

	funds := new(big.Int).Mul(big.NewInt(1_000_000), big.NewInt(cparams.Ether))
	alloc := types.GenesisAlloc{
		crypto.PubkeyToAddress(deployerKey.PublicKey): {Balance: new(big.Int).Set(funds)},
	}
	for _, k := range senderKeys {
		alloc[crypto.PubkeyToAddress(k.PublicKey)] = types.Account{Balance: new(big.Int).Set(funds)}
	}

	gspec := &core.Genesis{
		Config:   cparams.TestChainConfig,
		Alloc:    alloc,
		GasLimit: defaultGasLimit,
		BaseFee:  big.NewInt(ap3.InitialBaseFee),
	}
	engine := dummy.NewCoinbaseFaker()
	signer := types.LatestSigner(gspec.Config)
	gasPrice := new(big.Int).Mul(big.NewInt(1000), big.NewInt(ap3.InitialBaseFee))
	bytecode := common.FromHex(contracts.BenchmarkStorageMetaData.Bin)
	contractAddr := crypto.CreateAddress(crypto.PubkeyToAddress(deployerKey.PublicKey), 0)

	// Block 0 deploys the contract; block j+1 runs measurement job j, funded with
	// exactly repackTxGasLimit(op, keys) so an under-reservation surfaces as an
	// out-of-gas (Failed) receipt.
	_, _, receipts, err := core.GenerateChainWithGenesis(gspec, engine, len(jobs)+1, 60,
		func(blockIdx int, bg *core.BlockGen) {
			if blockIdx == 0 {
				tx, signErr := types.SignTx(
					types.NewContractCreation(0, common.Big0, 1_000_000, gasPrice, bytecode),
					signer, deployerKey,
				)
				if signErr != nil {
					panic(signErr)
				}
				bg.AddTx(tx)
				return
			}
			j := jobs[blockIdx-1]
			keyIDs := make([]int, j.keys)
			for i := range keyIDs {
				keyIDs[i] = j.slotBase + i
			}
			calldata, packErr := packCalldata(parsedABI, Config{Operation: j.op, HashRounds: j.rounds}, keyIDs)
			if packErr != nil {
				panic(packErr)
			}
			tx, signErr := types.SignTx(
				types.NewTransaction(0, contractAddr, common.Big1, repackTxGasLimit(j.op, j.keys, j.rounds), gasPrice, calldata),
				signer, senderKeys[blockIdx-1],
			)
			if signErr != nil {
				panic(signErr)
			}
			bg.AddTx(tx)
		},
	)
	if err != nil {
		t.Fatalf("GenerateChainWithGenesis: %v", err)
	}

	t.Logf("%-6s %6s %6s %10s %10s %8s", "op", "keys", "rounds", "used", "cap", "cap/used")
	for idx, j := range jobs {
		blockReceipts := receipts[idx+1]
		if len(blockReceipts) != 1 {
			t.Fatalf("job %d: expected 1 receipt, got %d", idx, len(blockReceipts))
		}
		r := blockReceipts[0]
		gasCap := repackTxGasLimit(j.op, j.keys, j.rounds)

		// Primary check: the tx ran with exactly the derived limit and must have
		// executed successfully — a Failed status here means out-of-gas, i.e. the
		// limit did not reserve enough.
		if r.Status != types.ReceiptStatusSuccessful {
			t.Errorf("%s keys=%d rounds=%d: limit %d did not reserve enough gas (receipt status %d, out-of-gas)",
				opName(j.op), j.keys, j.rounds, gasCap, r.Status)
			continue
		}

		// Secondary guard: on success r.GasUsed is the true cost, so confirm the
		// limit is not wastefully loose.
		used := r.GasUsed
		ratio := float64(gasCap) / float64(used)
		t.Logf("%-6s %6d %6d %10d %10d %8.4f", opName(j.op), j.keys, j.rounds, used, gasCap, ratio)
		if ratio > maxRepackGasLimitOverhead {
			t.Errorf("%s keys=%d rounds=%d: limit %d is %.0f%% over the %d gas used (too loose, wastes admission budget)",
				opName(j.op), j.keys, j.rounds, gasCap, (ratio-1)*100, used)
		}
	}
}

func opName(op OperationType) string {
	switch op {
	case ReadOnly:
		return "read"
	case WriteOnly:
		return "write"
	case ReadWrite:
		return "rw"
	default:
		return "?"
	}
}
