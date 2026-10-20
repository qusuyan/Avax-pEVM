package blockexecutor

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
)

// informedScheduler hands out execution tasks in dependency order. It is
// built from a DependencyDAG (doc/done/informed_executor_todo.md §2.2): every
// transaction starts with an in-degree equal to the number of its
// predecessors, becomes ready when the last of them finishes, and is handed
// out once. There are no validation tasks and no re-execution: the DAG is
// trusted to name every transaction a read depends on, so a transaction
// that runs after all its predecessors finished sees exactly the versions
// it would see in sequential execution.
//
// The ready set is a buffered channel: each transaction is sent exactly
// once, so a buffer of txCount never blocks a sender, and the finish that
// completes the block closes it so idle workers wake up and exit. Among
// ready transactions the order is release order; with an exact DAG no two
// ready transactions conflict, so it is immaterial.
type informedScheduler struct {
	txCount int
	// succs[a] lists every b with an edge a -> b, so finishing a can release b.
	succs [][]uint32
	// pending[b] is the number of predecessors of b that have not finished.
	pending []atomic.Int32
	// ready carries the transactions whose predecessors have all finished;
	// closed once every transaction has finished.
	ready chan int
	// executed counts finished transactions; the block is done when it
	// reaches txCount.
	executed atomic.Int64
	// stopped is closed by stop() to make every waiting next() return.
	stopped  chan struct{}
	stopOnce sync.Once
	// stalls counts the times a worker asked for a task and found none ready
	// with the block unfinished, so had to wait: the executor's measure of
	// how much the DAG serializes the block.
	stalls atomic.Int64
}

// newInformedScheduler validates the DAG against the block's transaction
// count and builds the successor lists and in-degrees.
func newInformedScheduler(dag *DependencyDAG, txCount int) (*informedScheduler, error) {
	if err := dag.ValidateForBlock(txCount); err != nil {
		return nil, &DependencyDAGError{Stage: "parse", Err: err}
	}
	s := &informedScheduler{
		txCount: txCount,
		succs:   make([][]uint32, txCount),
		pending: make([]atomic.Int32, txCount),
		ready:   make(chan int, txCount),
		stopped: make(chan struct{}),
	}
	for b, preds := range dag.Preds {
		s.pending[b].Store(int32(len(preds)))
		for _, a := range preds {
			s.succs[a] = append(s.succs[a], uint32(b))
		}
		if len(preds) == 0 {
			s.ready <- b
		}
	}
	if txCount == 0 {
		close(s.ready)
	}
	return s, nil
}

// next blocks until a transaction is ready and returns it, or returns false
// when the block is done, stop was called or ctx is cancelled. A wait with
// the block unfinished counts as one stall.
func (s *informedScheduler) next(ctx context.Context) (int, bool) {
	select {
	case tx, ok := <-s.ready:
		return tx, ok
	default:
	}
	if s.done() {
		return 0, false
	}
	s.stalls.Add(1)
	select {
	case tx, ok := <-s.ready:
		return tx, ok
	case <-ctx.Done():
		return 0, false
	case <-s.stopped:
		return 0, false
	}
}

// finish marks txIndex executed: every successor whose last predecessor this
// was becomes ready. Successors are released before the executed counter
// moves, so the finish that brings the counter to txCount knows no send can
// follow and closes the ready channel.
func (s *informedScheduler) finish(txIndex int) {
	for _, b := range s.succs[txIndex] {
		if s.pending[b].Add(-1) == 0 {
			s.ready <- int(b)
		}
	}
	if s.executed.Add(1) == int64(s.txCount) {
		close(s.ready)
	}
}

// stop makes every current and future next() return false. Idempotent.
func (s *informedScheduler) stop() {
	s.stopOnce.Do(func() { close(s.stopped) })
}

// done reports whether every transaction has finished.
func (s *informedScheduler) done() bool {
	return s.executed.Load() >= int64(s.txCount)
}

// DependencyDAGError reports a dependency DAG the informed executor cannot
// run: none installed, or one that does not describe the block.
type DependencyDAGError struct {
	Stage string
	Err   error
}

func (e *DependencyDAGError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("informed: invalid dependency DAG (%s): %v", e.Stage, e.Err)
}

func (e *DependencyDAGError) Unwrap() error { return e.Err }
