package blockexecutor

import (
	"context"
	"math/rand/v2"
	"sort"
	"testing"
)

// The notification log hands entries to the claimer in (gas, worker, seq)
// order however they were pushed.
func TestDetWrapLogOrdersEntries(t *testing.T) {
	var l detWrapLog[int]
	rng := rand.New(rand.NewPCG(1, 2))
	var want []detWrapEntry[int]
	for i := 0; i < 500; i++ {
		e := detWrapEntry[int]{gas: uint64(rng.IntN(40)), worker: rng.IntN(5), seq: uint64(i), n: i}
		want = append(want, e)
		l.push(e)
		if i%37 == 0 {
			l.drain() // interleave drains with pushes
		}
	}
	sort.Slice(want, func(i, j int) bool { return detWrapEntryLess(&want[i], &want[j]) })
	l.drain()
	for i := range want {
		if got := l.pop(); got != want[i] {
			t.Fatalf("pop %d: got %+v, want %+v", i, got, want[i])
		}
	}
	if !l.empty() {
		t.Fatal("log not empty after popping every entry")
	}
}

// recordingBase is a detWrapBase that records what it materializes.
type recordingBase struct {
	materialized []int
	enablingOf   func(n int) bool
}

func (b *recordingBase) materialize(n int, _ uint64) { b.materialized = append(b.materialized, n) }
func (b *recordingBase) nextTask(int, uint64) (int, detWrapNextKind, error) {
	return 0, detWrapNone, nil
}
func (b *recordingBase) enabling(n int) bool {
	if b.enablingOf == nil {
		return true
	}
	return b.enablingOf(n)
}
func (b *recordingBase) drained() bool { return true }
func (b *recordingBase) runTask(context.Context, int, int, uint64, int64) (int, bool, error) {
	return 0, false, nil
}

// Gas-strict visibility materializes entries strictly below the claimer's
// gas; position-inclusive visibility also those at the claimer's gas from
// workers up to and including the claimer.
func TestDetWrapperVisibility(t *testing.T) {
	entries := []detWrapEntry[int]{
		{gas: 9, worker: 3, n: 1},
		{gas: 10, worker: 0, n: 2},
		{gas: 10, worker: 2, n: 3},
		{gas: 10, worker: 3, n: 4},
		{gas: 11, worker: 0, n: 5},
	}
	for _, tc := range []struct {
		name       string
		visibility detWrapVisibility
		want       []int
	}{
		{"gas-strict", detWrapGasStrict, []int{1}},
		{"position-inclusive", detWrapPositionInclusive, []int{1, 2, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := &recordingBase{}
			w := newDetWrapper[int, int](detWrapConfig{name: "test", workers: 4, visibility: tc.visibility}, nil, base)
			for _, e := range entries {
				w.log.push(e)
			}
			w.materializeLocked(10, 2) // claimer: worker 2 at gas 10
			if len(base.materialized) != len(tc.want) {
				t.Fatalf("materialized %v, want %v", base.materialized, tc.want)
			}
			for i := range tc.want {
				if base.materialized[i] != tc.want[i] {
					t.Fatalf("materialized %v, want %v", base.materialized, tc.want)
				}
			}
		})
	}
}

// Skip-ahead targets the earliest pending notification that can enable a
// task, skipping earlier ones that cannot.
func TestDetWrapperMinEnablingPending(t *testing.T) {
	base := &recordingBase{enablingOf: func(n int) bool { return n%2 == 0 }}
	w := newDetWrapper[int, int](detWrapConfig{name: "test", workers: 2}, nil, base)
	if _, ok := w.minEnablingPendingLocked(); ok {
		t.Fatal("empty log reported a pending notification")
	}
	w.log.push(detWrapEntry[int]{gas: 30, worker: 0, n: 3})
	w.log.push(detWrapEntry[int]{gas: 50, worker: 1, n: 4})
	w.log.push(detWrapEntry[int]{gas: 40, worker: 0, n: 6})
	w.log.push(detWrapEntry[int]{gas: 20, worker: 1, n: 1})
	if g, ok := w.minEnablingPendingLocked(); !ok || g != 40 {
		t.Fatalf("min enabling pending = %d, %v; want 40", g, ok)
	}
	base.enablingOf = func(int) bool { return false }
	if _, ok := w.minEnablingPendingLocked(); ok {
		t.Fatal("no entry enables a task, but one was reported")
	}
}
