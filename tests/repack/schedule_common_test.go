package repack

import (
	"fmt"
	"math/rand/v2"
	"sort"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
)

// valCollides reports whether two validate tasks, each validationGasPerTx
// long, fail the prebuilt-schedule executor's Rule 3 check as a pair: the one
// first in packed (gas, worker) order commits at its start plus
// validationGasPerTx, on its worker, which must not be past where the other
// starts.
func valCollides(a, b Placement) bool {
	if a.StartGas > b.StartGas || (a.StartGas == b.StartGas && a.WorkerID > b.WorkerID) {
		a, b = b, a
	}
	if a.StartGas == b.StartGas && a.WorkerID == b.WorkerID {
		return true
	}
	commitGas := a.StartGas + validationGasPerTx
	return commitGas > b.StartGas || (commitGas == b.StartGas && a.WorkerID > b.WorkerID)
}

func placeVal(placed []PackedTx, startGas uint64, workerID int) []PackedTx {
	v := PackedTx{Validate: Placement{WorkerID: workerID, StartGas: startGas, EndGas: startGas + validationGasPerTx}}
	i := sort.Search(len(placed), func(i int) bool { return placed[i].Validate.StartGas > startGas })
	placed = append(placed, PackedTx{})
	copy(placed[i+1:], placed[i:])
	placed[i] = v
	return placed
}

func TestResolveValCollisions(t *testing.T) {
	withValidationGas(t, blockexecutor.ValidationClockGas)
	// A validate task on worker 1 from 1,000 commits at (1,700, 1).
	placed := placeVal(nil, 1_000, 1)
	for _, tc := range []struct {
		proposed uint64
		worker   int
		want     uint64
	}{
		{proposed: 1_000, worker: 0, want: 1_701},
		{proposed: 1_000, worker: 2, want: 1_701},
		{proposed: 1_500, worker: 0, want: 1_701},
		{proposed: 1_500, worker: 2, want: 1_700},
		{proposed: 1_700, worker: 0, want: 1_701},
		{proposed: 1_700, worker: 2, want: 1_700},
		{proposed: 1_701, worker: 0, want: 1_701},
		// Before it: committing at (1,000, 0) is before (1,000, 1).
		{proposed: 300, worker: 0, want: 300},
		{proposed: 300, worker: 2, want: 1_700},
		{proposed: 301, worker: 0, want: 1_701},
		{proposed: 299, worker: 2, want: 299},
	} {
		if got := resolveValCollisions(placed, tc.proposed, tc.worker); got != tc.want {
			t.Errorf("proposed %d on worker %d: got %d, want %d", tc.proposed, tc.worker, got, tc.want)
		}
	}
}

// Validate tasks placed one after another by resolveValCollisions start no
// lower than proposed and collide with none placed before them, at any width.
func TestResolveValCollisionsLeavesNoCollision(t *testing.T) {
	for _, width := range []uint64{1, 2, 3, 700} {
		t.Run(fmt.Sprintf("width %d", width), func(t *testing.T) {
			withValidationGas(t, width)
			rng := rand.New(rand.NewPCG(1, width))
			for range 50 {
				var placed []PackedTx
				for range 60 {
					proposed := rng.Uint64N(40 * width)
					worker := rng.IntN(4)
					got := resolveValCollisions(placed, proposed, worker)
					if got < proposed {
						t.Fatalf("proposed %d on worker %d, got lower %d", proposed, worker, got)
					}
					v := Placement{WorkerID: worker, StartGas: got, EndGas: got + width}
					for _, prior := range placed {
						if valCollides(prior.Validate, v) {
							t.Fatalf("proposed %d on worker %d, got %d, which collides with %+v", proposed, worker, got, prior.Validate)
						}
					}
					placed = placeVal(placed, got, worker)
				}
			}
		})
	}
}

// resolveValCollisionsSingleGas is resolveValCollisions as it was when
// validate tasks took 1 gas.
func resolveValCollisionsSingleGas(placed []PackedTx, proposed uint64, workerID int) uint64 {
	lowerBound := proposed
	if proposed > 0 {
		lowerBound = proposed - 1
	}
	i := sort.Search(len(placed), func(i int) bool {
		return placed[i].Validate.StartGas >= lowerBound
	})
	for ; i < len(placed); i++ {
		prior := &placed[i].Validate
		if prior.StartGas > proposed+1 {
			break
		}
		switch {
		case prior.StartGas == proposed:
			proposed = prior.StartGas + 2
		case prior.StartGas+1 == proposed && workerID < prior.WorkerID:
			proposed = prior.StartGas + 2
		case prior.StartGas == proposed+1 && workerID > prior.WorkerID:
			proposed = prior.StartGas + 1
		}
	}
	return proposed
}

// With 1-gas validate tasks, resolveValCollisions places them as it did before
// it took their width into account.
func TestResolveValCollisionsSingleGasUnchanged(t *testing.T) {
	withValidationGas(t, 1)
	rng := rand.New(rand.NewPCG(2, 1))
	for range 200 {
		var placed []PackedTx
		for range 40 {
			proposed, worker := rng.Uint64N(60), rng.IntN(4)
			got := resolveValCollisions(placed, proposed, worker)
			if want := resolveValCollisionsSingleGas(placed, proposed, worker); got != want {
				t.Fatalf("proposed %d on worker %d among %d placed: got %d, want %d", proposed, worker, len(placed), got, want)
			}
			placed = placeVal(placed, got, worker)
		}
	}
}

func TestAfterValidation(t *testing.T) {
	withValidationGas(t, 1)
	if got := afterValidation(10); got != 12 {
		t.Fatalf("1-gas validate tasks: afterValidation(10) = %d, want 12", got)
	}
	withValidationGas(t, blockexecutor.ValidationClockGas)
	if got, want := afterValidation(10), 10+blockexecutor.ValidationClockGas+1; got != want {
		t.Fatalf("afterValidation(10) = %d, want %d", got, want)
	}
}

func TestScheduleFromBlockCarriesValidationGas(t *testing.T) {
	withValidationGas(t, blockexecutor.ValidationClockGas)
	block := &PackedBlock{Txs: []PackedTx{{
		Execute:  Placement{WorkerID: 0, StartGas: 0, EndGas: 21_000},
		Validate: Placement{WorkerID: 0, StartGas: 21_001, EndGas: 21_001 + blockexecutor.ValidationClockGas},
	}}}
	schedule := scheduleFromBlock(block)
	if schedule.ValidationGas != blockexecutor.ValidationClockGas {
		t.Fatalf("schedule's ValidationGas %d, want %d", schedule.ValidationGas, blockexecutor.ValidationClockGas)
	}
	if got := schedule.Txs[0].Validate; got.Gas != 21_001 || got.WorkerID != 0 {
		t.Fatalf("validate slot %+v, want gas 21,001 on worker 0", got)
	}
}

// At the width that schedules are laid out with, the cross-worker policy
// starts a transaction that reads what another wrote, and validates one that
// overwrites what another read or wrote, past the end of the other's validate
// task; and no two validate tasks of the block collide.
func TestCrossWorkerPlacesAroundWideValidateTasks(t *testing.T) {
	withValidationGas(t, blockexecutor.ValidationClockGas)
	policy := newCrossWorkerPolicy(t, 3, 1_000_000)
	a := AccessSet{"slot:a": {}}
	pushIncluded(t, policy, candidateWithAccess(0, 50_000, 40_000, nil, a), "writer")
	pushIncluded(t, policy, candidateWithAccess(1, 50_000, 30_000, nil, AccessSet{"slot:b": {}}), "independent")
	pushIncluded(t, policy, candidateWithAccess(2, 50_000, 20_000, a, nil), "reader")
	pushIncluded(t, policy, candidateWithAccess(3, 50_000, 20_000, nil, a), "second writer")
	pushIncluded(t, policy, candidateWithAccess(4, 50_000, 25_000, nil, nil), "another independent")
	block, schedule, err := policy.ForceEmitCurrent()
	if err != nil || block == nil || schedule == nil {
		t.Fatalf("force emit: block %v schedule %v err %v", block, schedule, err)
	}
	if schedule.ValidationGas != blockexecutor.ValidationClockGas {
		t.Fatalf("schedule's ValidationGas %d, want %d", schedule.ValidationGas, blockexecutor.ValidationClockGas)
	}
	bySeq := make(map[uint64]PackedTx)
	for i, tx := range block.Txs {
		bySeq[tx.Candidate.Sequence] = tx
		if got := tx.Validate.EndGas - tx.Validate.StartGas; got != blockexecutor.ValidationClockGas {
			t.Fatalf("tx %d's validate task spans %d, want %d", tx.Candidate.Sequence, got, blockexecutor.ValidationClockGas)
		}
		for _, other := range block.Txs[:i] {
			if valCollides(other.Validate, tx.Validate) {
				t.Fatalf("validate tasks %+v and %+v collide", other.Validate, tx.Validate)
			}
		}
	}
	writer, reader, secondWriter := bySeq[0], bySeq[2], bySeq[3]
	for _, dep := range []struct {
		name  string
		start uint64
		after Placement
	}{
		{"the reader's execution after the writer's validation", reader.Execute.StartGas, writer.Validate},
		{"the second writer's validation after the writer's", secondWriter.Validate.StartGas, writer.Validate},
		{"the second writer's validation after the reader's", secondWriter.Validate.StartGas, reader.Validate},
	} {
		if want := afterValidation(dep.after.StartGas); dep.start < want {
			t.Errorf("%s: starts at %d, want at least %d", dep.name, dep.start, want)
		}
	}
}
