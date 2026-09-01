package parallel

import (
	"math/rand"
	"testing"

	"github.com/holiman/uint256"
)

// referenceForwardBalanceFold is an independent increasing-txIndex-order
// implementation of the balance semantics (the shape of the original
// aggregateBalanceBefore): retracts contribute nothing, a Set resets the
// accumulator and clears any pending estimate, deltas merge, an uncleared
// estimate blocks, and a trailing delta (or an all-delta chain) resolves
// against the baseline. The decreasing-order production fold must agree on
// every history.
func referenceForwardBalanceFold(entries []struct {
	txIndex int
	entry   detValueEntry
}, cutoffGas uint64, readerTx int, baseline uint64) (resolved uint64, latestVersion ObjectVersion, estimateTx int, hasAny bool) {
	estimateTx = -1
	latestVersion = COMMITTED_VERSION
	var acc *BalanceWrite
	// Per tx (increasing order), the contribution is the highest-gas visible
	// entry; entries arrive grouped by tx in increasing gas order already.
	type contribution struct {
		txIndex int
		entry   detValueEntry
	}
	var contribs []contribution
	for _, e := range entries {
		if e.txIndex >= readerTx || e.entry.gas >= cutoffGas {
			continue
		}
		if n := len(contribs); n > 0 && contribs[n-1].txIndex == e.txIndex {
			contribs[n-1].entry = e.entry // higher gas within the tx wins
		} else {
			contribs = append(contribs, contribution{txIndex: e.txIndex, entry: e.entry})
		}
	}
	for _, c := range contribs {
		if c.entry.kind == detEntryRetract {
			continue
		}
		if c.entry.kind == detEntryEstimate {
			estimateTx = c.txIndex
			continue
		}
		hasAny = true
		latestVersion = BlockSTMVersion(c.txIndex, c.entry.incarnation)
		bw, ok := c.entry.value.BalanceWrite()
		if !ok {
			continue
		}
		if bw.Kind == BalanceWriteSet {
			estimateTx = -1
		}
		merged, keep := mergeBalanceWrites(acc, bw)
		if keep {
			acc = merged
		} else {
			acc = &BalanceWrite{Kind: BalanceWriteDelta}
		}
	}
	if estimateTx >= 0 {
		return 0, 0, estimateTx, hasAny
	}
	if !hasAny || acc == nil {
		return baseline, COMMITTED_VERSION, -1, hasAny && acc != nil
	}
	base := uint256.NewInt(baseline)
	out := resolveBalanceWrite(base, acc)
	if out == nil {
		out = new(uint256.Int)
	}
	return out.Uint64(), latestVersion, -1, true
}

// The decreasing-order production fold must agree with the independent
// forward reference on randomized histories: mixed Set/Delta/Retract/
// Estimate entries across many transactions, multiple incarnations per
// transaction, and arbitrary gas stamps relative to the cutoff.
func TestDetBlockSTMBalanceFoldMatchesForwardReference(t *testing.T) {
	const baseline = 1_000_000
	rng := rand.New(rand.NewSource(0xdeadbeef))

	for iter := 0; iter < 500; iter++ {
		history := &detValueHistory{}
		type flatEntry struct {
			txIndex int
			entry   detValueEntry
		}
		var flat []flatEntry

		txCount := 2 + rng.Intn(8)
		gas := uint64(1)
		for tx := 0; tx < txCount; tx++ {
			entries := 1 + rng.Intn(3)
			for inc := 0; inc < entries; inc++ {
				gas += uint64(1 + rng.Intn(50))
				var e detValueEntry
				switch rng.Intn(6) {
				case 0:
					e = detValueEntry{gas: gas, incarnation: uint32(inc), kind: detEntryRetract}
				case 1:
					e = detValueEntry{gas: gas, incarnation: uint32(inc), kind: detEntryEstimate}
				case 2, 3:
					e = detValueEntry{gas: gas, incarnation: uint32(inc), kind: detEntryConcrete,
						value: NewBalanceSetValue(uint256.NewInt(uint64(rng.Intn(10_000))))}
				default:
					neg := rng.Intn(2) == 0
					e = detValueEntry{gas: gas, incarnation: uint32(inc), kind: detEntryConcrete,
						value: NewBalanceDeltaValue(neg, uint256.NewInt(uint64(rng.Intn(500))))}
				}
				history.append(tx, e)
				flat = append(flat, flatEntry{txIndex: tx, entry: e})
			}
		}

		for probe := 0; probe < 8; probe++ {
			readerTx := 1 + rng.Intn(txCount+1)
			cutoff := uint64(1 + rng.Intn(int(gas)+20))

			gotResolved, gotVersion, gotEstimate, gotHasAny, err := history.foldBalance(cutoff, readerTx, func() (*uint256.Int, error) {
				return uint256.NewInt(baseline), nil
			})
			if err != nil {
				t.Fatalf("iter %d probe %d: fold error %v", iter, probe, err)
			}

			refEntries := make([]struct {
				txIndex int
				entry   detValueEntry
			}, len(flat))
			for i, f := range flat {
				refEntries[i].txIndex = f.txIndex
				refEntries[i].entry = f.entry
			}
			wantResolved, wantVersion, wantEstimate, wantHasAny := referenceForwardBalanceFold(refEntries, cutoff, readerTx, baseline)

			if gotEstimate != wantEstimate {
				t.Fatalf("iter %d probe %d (cutoff %d, reader %d): estimateTx got %d want %d", iter, probe, cutoff, readerTx, gotEstimate, wantEstimate)
			}
			if wantEstimate >= 0 {
				continue
			}
			if gotHasAny != wantHasAny {
				t.Fatalf("iter %d probe %d (cutoff %d, reader %d): hasAny got %v want %v", iter, probe, cutoff, readerTx, gotHasAny, wantHasAny)
			}
			if !wantHasAny {
				continue
			}
			if gotVersion != wantVersion {
				t.Fatalf("iter %d probe %d (cutoff %d, reader %d): latest version got %d want %d", iter, probe, cutoff, readerTx, gotVersion, wantVersion)
			}
			if gotResolved == nil || gotResolved.Uint64() != wantResolved {
				t.Fatalf("iter %d probe %d (cutoff %d, reader %d): resolved got %v want %d", iter, probe, cutoff, readerTx, gotResolved, wantResolved)
			}
		}
	}
}
