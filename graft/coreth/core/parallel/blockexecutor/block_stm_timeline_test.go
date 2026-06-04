package blockexecutor

import (
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/crypto"
)

// TestBlockSTMLastIncarnationTimeline traces, for a read-hash-write workload at
// several conflict levels, when each transaction's FINAL (committed) incarnation
// runs and how much each incarnation costs. It is an analysis harness (run with
// -v), not a pass/fail correctness test: it answers "why is BlockSTM fast under
// conflict?" by showing (a) that workers stay busy on useful final-incarnation
// work even while re-executions happen, and (b) how first- vs subsequent-
// incarnation cost changes with per-tx compute (the caching effect).
func TestBlockSTMLastIncarnationTimeline(t *testing.T) {
	const (
		txCount = 600
		workers = 8
	)
	hotAddr := common.HexToAddress("0x000000000000000000000000000000000000c0de")

	// Each scenario fixes how many distinct storage slots the txCount RMW txns
	// share (fewer slots => more conflict) and how many keccak rounds each tx
	// spends (per-tx compute weight).
	scenarios := []struct {
		name   string
		slots  int // distinct keys the workload contends over
		rounds int
	}{
		// Single mutually-dependent chain, swept over per-tx hashing cost: does the
		// cost of a wasted re-execution grow with rounds, or stay cheap?
		{"single-chain/slots-1/rounds-1", 1, 1},
		{"single-chain/slots-1/rounds-50", 1, 50},
		{"single-chain/slots-1/rounds-200", 1, 200},
		{"no-conflict/rounds-50", txCount, 50}, // every tx its own slot
		{"moderate/slots-60/rounds-50", 60, 50},
		{"high/slots-8/rounds-50", 8, 50},
		{"high/slots-8/rounds-200", 8, 200},
	}

	for _, sc := range scenarios {
		sc := sc
		t.Run(sc.name, func(t *testing.T) {
			keyOf := func(txIndex int) common.Hash {
				return common.BigToHash(big.NewInt(int64(txIndex % sc.slots)))
			}
			// Per-tx geometric round counts (mean sc.rounds): most txns short, a
			// few long — realistic execution-time variance instead of uniform work.
			roundsOf := buildRoundsPlan("geometric", txCount, sc.rounds)
			t.Logf("%s: per-tx rounds geometric mean=%d total=%d max=%d", sc.name, sc.rounds, sumInts(roundsOf), maxInt(roundsOf))
			exec := func(_ context.Context, _ int, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
				slot := keyOf(txIndex)
				h := txState.GetState(hotAddr, slot)     // read (creates the conflict)
				for r := 0; r < roundsOf[txIndex]; r++ { // real CPU work, not cacheable
					h = crypto.Keccak256Hash(h[:])
				}
				txState.SetState(hotAddr, slot, h) // write back
				return &ExecutionResult{GasUsed: 1}, nil
			}

			env := newBlockSTMTestEnv(t, txCount, workers, nil, exec)
			res := runBlockSTM(t, env, workers)
			reportTimeline(t, sc.name, workers, res)
		})
	}
}

// reportTimeline prints the per-incarnation latency breakdown: (1) first-exec
// latency over ALL txns, and for txns that re-executed: (2) their first-exec
// latency and (3) their LAST (committed) incarnation's latency, plus wasted work.
func reportTimeline(t *testing.T, name string, workers int, res RunResult) {
	t.Helper()
	n := len(res.FirstExecutionTimes)

	var (
		totalReexec        int64
		reexecutedTxns     int
		firstSumAll        time.Duration
		reexecSum          time.Duration
		firstSumReexecd    time.Duration
		lastExecSumReexecd time.Duration
		lastExecSumAll     time.Duration
	)
	for i := 0; i < n; i++ {
		totalReexec += res.ReexecCounts[i]
		firstSumAll += res.FirstExecutionTimes[i]
		reexecSum += res.ReexecutionTimes[i]
		lastExecSumAll += res.LastExecutionTimes[i]
		if res.ReexecCounts[i] > 0 {
			reexecutedTxns++
			firstSumReexecd += res.FirstExecutionTimes[i]
			lastExecSumReexecd += res.LastExecutionTimes[i]
		}
	}

	mean := func(sum time.Duration, count int) time.Duration {
		if count == 0 {
			return 0
		}
		return sum / time.Duration(count)
	}

	t.Logf("=== %s ===", name)
	t.Logf("txns=%d workers=%d total-incarnations=%d reexec-attempts=%d reexecuted-txns=%d",
		n, workers, int64(n)+totalReexec, totalReexec, reexecutedTxns)
	t.Logf("(1) first-exec, all txns:         %v", mean(firstSumAll, n).Round(time.Nanosecond))
	t.Logf("(2) first-exec, reexecuted txns:  %v", mean(firstSumReexecd, reexecutedTxns).Round(time.Nanosecond))
	t.Logf("(3) last reexec, reexecuted txns: %v", mean(lastExecSumReexecd, reexecutedTxns).Round(time.Nanosecond))

	// Wasted work = time across ALL incarnations minus the final (committed) ones.
	totalIncWork := firstSumAll + reexecSum
	wasted := totalIncWork - lastExecSumAll
	pct := 0.0
	if totalIncWork > 0 {
		pct = 100 * float64(wasted) / float64(totalIncWork)
	}
	t.Logf("work: total-incarnation=%v useful(final)=%v wasted=%v (%.0f%% wasted)",
		totalIncWork.Round(time.Microsecond), lastExecSumAll.Round(time.Microsecond), wasted.Round(time.Microsecond), pct)
}
