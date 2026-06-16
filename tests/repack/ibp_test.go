package repack

import "testing"

func r(keys ...string) []string             { return keys }
func w(keys ...string) []string             { return keys }
func rw(reads, writes []string) [2][]string { return [2][]string{reads, writes} }

// seqFillLongestChain pushes the given (reads, writes) transactions, in order,
// through a SequentialFillPolicy (sized so they all fit one block), force-emits,
// and returns the block's longest RAW dependency chain. Exercises the real
// policy path that stamps PackedBlock.LongestChain.
func seqFillLongestChain(t *testing.T, txs ...[2][]string) int {
	t.Helper()
	policy, err := NewSequentialFillPolicy(Constraints{GasLimit: 1_000_000})
	if err != nil {
		t.Fatalf("new sequential_fill policy: %v", err)
	}
	for i, x := range txs {
		rs := AccessSet{}
		for _, k := range x[0] {
			rs[k] = struct{}{}
		}
		ws := AccessSet{}
		for _, k := range x[1] {
			ws[k] = struct{}{}
		}
		res, err := policy.PushCandidate(candidateWithAccess(uint64(i), 100, 1, rs, ws))
		if err != nil {
			t.Fatalf("push tx %d: %v", i, err)
		}
		if !res.CandidateIncluded {
			t.Fatalf("tx %d unexpectedly not included", i)
		}
	}
	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if block == nil {
		return 0
	}
	return block.LongestChain
}

// TestPolicyLongestRAWChain checks RAW-only depth (computed during packing) over
// the standard conflict shapes. Only read-after-write chains; WAW/WAR and
// read-read do not.
func TestPolicyLongestRAWChain(t *testing.T) {
	cases := []struct {
		name string
		txs  [][2][]string
		want int
	}{
		// Each tx writes its own distinct key: no RAW edges.
		{"all-independent", [][2][]string{rw(r(), w("a")), rw(r(), w("b")), rw(r(), w("c"))}, 1},
		// Read-modify-write the same key: one serial RAW chain.
		{"fully-serial", [][2][]string{rw(r("x"), w("x")), rw(r("x"), w("x")), rw(r("x"), w("x")), rw(r("x"), w("x"))}, 4},
		// Two independent RAW chains of length 2 interleaved.
		{"two-chains", [][2][]string{rw(r("x"), w("x")), rw(r("y"), w("y")), rw(r("x"), w("x")), rw(r("y"), w("y"))}, 2},
		// Read-read on the same key does NOT create a dependency.
		{"read-read-no-conflict", [][2][]string{rw(r("x"), w()), rw(r("x"), w()), rw(r("x"), w())}, 1},
		// WAR is resolved by the multi-version store: a later writer does NOT
		// depend on an earlier reader.
		{"war-not-a-dependency", [][2][]string{rw(r("x"), w()), rw(r(), w("x"))}, 1},
		// WAW: two writers of a key with no reader do NOT chain.
		{"waw-not-a-dependency", [][2][]string{rw(r(), w("x")), rw(r(), w("x"))}, 1},
		// Pure RAW chain: writer -> reader/writer -> reader.
		{"raw-chain", [][2][]string{rw(r(), w("x")), rw(r("x"), w("x")), rw(r("x"), w())}, 3},
		// Every tx writes a shared key (e.g. coinbase fee balance) nobody reads:
		// write-only state never chains.
		{"write-only-shared-key", [][2][]string{rw(r(), w("a", "bal")), rw(r(), w("b", "bal")), rw(r(), w("c", "bal"))}, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := seqFillLongestChain(t, tc.txs...); got != tc.want {
				t.Errorf("LongestChain = %d, want %d", got, tc.want)
			}
		})
	}
}

// wtx is a transaction with explicit per-tx weights for the weighted-chain tests.
type wtx struct {
	reads, writes []string
	gas           uint64
	nanos         int64
}

// seqFillWeightedChains pushes weighted txs through a SequentialFillPolicy and
// returns (unit, gas, time) longest chains. Each tx's gas limit equals its weight
// so they all fit the 1M block.
func seqFillWeightedChains(t *testing.T, txs ...wtx) (int, uint64, int64) {
	t.Helper()
	policy, err := NewSequentialFillPolicy(Constraints{GasLimit: 1_000_000})
	if err != nil {
		t.Fatalf("new sequential_fill policy: %v", err)
	}
	for i, x := range txs {
		rs := AccessSet{}
		for _, k := range x.reads {
			rs[k] = struct{}{}
		}
		ws := AccessSet{}
		for _, k := range x.writes {
			ws[k] = struct{}{}
		}
		c := candidateWithAccess(uint64(i), x.gas, x.gas, rs, ws)
		c.Metadata.ExecNanos = x.nanos
		res, err := policy.PushCandidate(c)
		if err != nil {
			t.Fatalf("push tx %d: %v", i, err)
		}
		if !res.CandidateIncluded {
			t.Fatalf("tx %d unexpectedly not included", i)
		}
	}
	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if block == nil {
		return 0, 0, 0
	}
	return block.LongestChain, block.LongestGasChain, block.LongestTimeChain
}

// TestPolicyWeightedLongestChains checks the gas- and time-weighted critical paths
// against the unweighted one: weights sum along a RAW chain, and because the
// weights differ the maximizing chain can differ (a single heavy tx outweighs a
// longer chain of cheap txs).
func TestPolicyWeightedLongestChains(t *testing.T) {
	// A 2-hop RAW chain of cheap txs (x) running parallel to one expensive
	// singleton (y). Unit picks the 2-hop chain; gas/time pick the singleton.
	unit, gas, tm := seqFillWeightedChains(t,
		wtx{writes: w("x"), gas: 10, nanos: 1},
		wtx{reads: r("x"), writes: w("x"), gas: 10, nanos: 1},
		wtx{writes: w("y"), gas: 100, nanos: 50},
	)
	if unit != 2 || gas != 100 || tm != 50 {
		t.Errorf("divergent shapes: unit=%d gas=%d time=%d, want 2/100/50", unit, gas, tm)
	}

	// A pure 3-hop RAW chain: every weight sums along the single path.
	unit, gas, tm = seqFillWeightedChains(t,
		wtx{writes: w("x"), gas: 10, nanos: 2},
		wtx{reads: r("x"), writes: w("x"), gas: 20, nanos: 3},
		wtx{reads: r("x"), gas: 30, nanos: 4},
	)
	if unit != 3 || gas != 60 || tm != 9 {
		t.Errorf("summed chain: unit=%d gas=%d time=%d, want 3/60/9", unit, gas, tm)
	}
}

func TestIntraBlockParallelism(t *testing.T) {
	if got := (PackedBlock{Txs: make([]PackedTx, 6), LongestChain: 2}).IntraBlockParallelism(); got != 3.0 {
		t.Errorf("IBP = %v, want 3.0 (6 txns / chain 2)", got)
	}
	if got := (PackedBlock{}).IntraBlockParallelism(); got != 0 {
		t.Errorf("empty block IBP = %v, want 0", got)
	}
}
