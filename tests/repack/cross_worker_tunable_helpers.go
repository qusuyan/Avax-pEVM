package repack

import "sort"

// findValGapWith is a package-level twin of
// CrossWorkerConflictPolicy.findValGap, parameterized on the placed slice so
// the tunable policy can reuse the exact validation-gap search (including the
// Rule 3 collision resolution) without modifying the baseline file.
//
// HAZARD: this body is duplicated, verbatim, from
// CrossWorkerConflictPolicy.findValGap. The investigation brief asks that the
// baseline file not be modified, so the two are kept in sync by hand — any
// change to the Rule 3 collision logic must be applied to both.
func findValGapWith(placed []PackedTx, tasks []queueEntry, lo, queueGasLimit uint64, workerID int) (uint64, uint64, bool) {
	if validationGasPerTx > queueGasLimit {
		return 0, 0, false
	}
	i := sort.Search(len(tasks), func(j int) bool {
		return tasks[j].endGas > lo
	})
	var prevEnd uint64
	if i > 0 {
		prevEnd = tasks[i-1].endGas
	}
	proposed := lo
	if prevEnd > proposed {
		proposed = prevEnd
	}
	for {
		nextStart := queueGasLimit
		if i < len(tasks) {
			nextStart = tasks[i].startGas
		}
		for proposed+validationGasPerTx <= nextStart {
			bumped := resolveValCollisions(placed, proposed, workerID)
			if bumped == proposed {
				return proposed, proposed - prevEnd, true
			}
			proposed = bumped
		}
		if i >= len(tasks) {
			return 0, 0, false
		}
		prevEnd = tasks[i].endGas
		proposed = prevEnd
		i++
	}
}

// sortSearchPlaced returns the insertion index that keeps placed sorted
// ascending by Validate.StartGas.
func sortSearchPlaced(placed []PackedTx, valStart uint64) int {
	return sort.Search(len(placed), func(i int) bool {
		return placed[i].Validate.StartGas >= valStart
	})
}
