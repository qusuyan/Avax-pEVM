package blockexecutor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/state"
)

// runInformed constructs the informed executor over env with the given DAG
// and runs it once, asserting the invariants every successful run must hold:
// one receipt per tx in index order, no estimates, no re-executions.
func runInformed(t *testing.T, env *blockSTMTestEnv, workers int, dag *DependencyDAG) RunResult {
	t.Helper()
	ex, err := newInformedExecutor(Config{Workers: workers}, env.runtime, dag)
	require.NoError(t, err)
	res, err := ex.Run(context.Background())
	require.NoError(t, err)
	require.Len(t, res.Receipts, len(env.runtime.Txs))
	for i, r := range res.Receipts {
		require.NotNil(t, r, "receipt %d", i)
		require.Equal(t, i, int(r.TransactionIndex))
	}
	require.False(t, env.blockState.HasEstimates())
	for i, n := range res.ReexecCounts {
		require.Zero(t, n, "tx %d re-executed", i)
	}
	return res
}

// newInformedTestEnv is newBlockSTMTestEnv with the Delta TxnState the
// informed executor requires (the env's default is Base).
func newInformedTestEnv(t *testing.T, txCount int, workers int, seed func(*state.StateDB), execute func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error)) *blockSTMTestEnv {
	t.Helper()
	return newBlockSTMTestEnvWithFactory(t, txCount, workers, parallel.NewParallelDeltaTxnState, seed, execute)
}

// dagOf builds a DependencyDAG from a predecessor table.
func dagOf(preds ...[]uint32) *DependencyDAG {
	return &DependencyDAG{Preds: preds}
}

// orderGuard records, from inside each transaction's execution, whether every
// DAG predecessor had already finished (published) when it started.
type orderGuard struct {
	dag        *DependencyDAG
	finished   []atomic.Bool
	violations atomic.Int64
	attempts   []atomic.Int64
}

func newOrderGuard(dag *DependencyDAG) *orderGuard {
	return &orderGuard{
		dag:      dag,
		finished: make([]atomic.Bool, dag.TxCount()),
		attempts: make([]atomic.Int64, dag.TxCount()),
	}
}

func (g *orderGuard) enter(txIndex int) {
	g.attempts[txIndex].Add(1)
	for _, a := range g.dag.Preds[txIndex] {
		if !g.finished[a].Load() {
			g.violations.Add(1)
		}
	}
}

func (g *orderGuard) leave(txIndex int) { g.finished[txIndex].Store(true) }

func (g *orderGuard) check(t *testing.T) {
	t.Helper()
	require.Zero(t, g.violations.Load(), "a transaction started before one of its predecessors finished")
	for i := range g.attempts {
		require.Equal(t, int64(1), g.attempts[i].Load(), "tx %d attempts", i)
	}
}

func TestInformedExecutorChainMatchesSerial(t *testing.T) {
	const txCount = 8
	addr := common.HexToAddress("0x4000000000000000000000000000000000000001")
	preds := make([][]uint32, txCount)
	for i := 1; i < txCount; i++ {
		preds[i] = []uint32{uint32(i - 1)}
	}
	dag := dagOf(preds...)
	guard := newOrderGuard(dag)

	exec := func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
		guard.enter(txIndex)
		defer guard.leave(txIndex)
		// Read-modify-write of one key: only correct if every predecessor's
		// write is visible.
		n := txState.GetNonce(addr)
		txState.SetNonce(addr, n+1)
		return &ExecutionResult{GasUsed: 1000}, nil
	}
	env := newInformedTestEnv(t, txCount, 4, nil, exec)
	res := runInformed(t, env, 4, dag)
	guard.check(t)
	require.Equal(t, uint64(txCount), env.statedb.GetNonce(addr))
	for i, r := range res.Receipts {
		require.Equal(t, uint64(1000*(i+1)), r.CumulativeGasUsed)
	}
	require.NotZero(t, res.TotalWorkerRunTime)
}

func TestInformedExecutorFanOutSeesTheWriterOnce(t *testing.T) {
	const txCount = 6
	addr := common.HexToAddress("0x4000000000000000000000000000000000000002")
	balAddrs := make([]common.Address, txCount)
	for i := range balAddrs {
		balAddrs[i] = common.HexToAddress(fmt.Sprintf("0x400000000000000000000000000000000000%04d", 100+i))
	}
	preds := make([][]uint32, txCount)
	for i := 1; i < txCount; i++ {
		preds[i] = []uint32{0}
	}
	dag := dagOf(preds...)
	guard := newOrderGuard(dag)
	var observed [txCount]atomic.Uint64

	exec := func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
		guard.enter(txIndex)
		defer guard.leave(txIndex)
		if txIndex == 0 {
			txState.SetNonce(addr, 7)
		} else {
			observed[txIndex].Store(txState.GetNonce(addr))
		}
		txState.AddBalance(balAddrs[txIndex], uint256.NewInt(uint64(txIndex+1)))
		return &ExecutionResult{GasUsed: 1}, nil
	}
	env := newInformedTestEnv(t, txCount, 4, nil, exec)
	runInformed(t, env, 4, dag)
	guard.check(t)
	for i := 1; i < txCount; i++ {
		require.Equal(t, uint64(7), observed[i].Load(), "tx %d read a stale nonce", i)
	}
	for i, a := range balAddrs {
		require.Equal(t, uint64(i+1), env.statedb.GetBalance(a).Uint64())
	}
}

func TestInformedExecutorDiamond(t *testing.T) {
	// tx0 writes a; tx1 reads a, writes b; tx2 reads a, writes c; tx3 reads b
	// and c. Balances stand in for keys.
	a := common.HexToAddress("0x4000000000000000000000000000000000000a00")
	b := common.HexToAddress("0x4000000000000000000000000000000000000b00")
	c := common.HexToAddress("0x4000000000000000000000000000000000000c00")
	d := common.HexToAddress("0x4000000000000000000000000000000000000d00")
	dag := dagOf(nil, []uint32{0}, []uint32{0}, []uint32{1, 2})
	guard := newOrderGuard(dag)

	exec := func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
		guard.enter(txIndex)
		defer guard.leave(txIndex)
		switch txIndex {
		case 0:
			txState.SetNonce(a, 5)
		case 1:
			txState.SetNonce(b, txState.GetNonce(a)*2)
		case 2:
			txState.SetNonce(c, txState.GetNonce(a)*3)
		case 3:
			txState.SetNonce(d, txState.GetNonce(b)+txState.GetNonce(c))
		}
		return &ExecutionResult{GasUsed: 1}, nil
	}
	env := newInformedTestEnv(t, 4, 4, nil, exec)
	runInformed(t, env, 4, dag)
	guard.check(t)
	require.Equal(t, uint64(25), env.statedb.GetNonce(d))
}

func TestInformedExecutorIndependentTxsWithOneWorker(t *testing.T) {
	const txCount = 5
	addrs := make([]common.Address, txCount)
	for i := range addrs {
		addrs[i] = common.HexToAddress(fmt.Sprintf("0x400000000000000000000000000000000000%04d", 200+i))
	}
	exec := func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
		require.Equal(t, 0, workerID)
		txState.AddBalance(addrs[txIndex], uint256.NewInt(10))
		return &ExecutionResult{GasUsed: 1}, nil
	}
	env := newInformedTestEnv(t, txCount, 1, nil, exec)
	runInformed(t, env, 1, dagOf(make([][]uint32, txCount)...))
	for _, a := range addrs {
		require.Equal(t, uint64(10), env.statedb.GetBalance(a).Uint64())
	}
}

func TestInformedExecutorEmptyBlock(t *testing.T) {
	env := newInformedTestEnv(t, 0, 2, nil, func(context.Context, int, int, parallel.TxnState) (*ExecutionResult, error) {
		t.Fatal("no transaction to execute")
		return nil, nil
	})
	res := runInformed(t, env, 2, dagOf())
	require.Empty(t, res.Receipts)
}

func TestInformedExecutorRejectsDAGNotMatchingBlock(t *testing.T) {
	exec := func(context.Context, int, int, parallel.TxnState) (*ExecutionResult, error) {
		return &ExecutionResult{GasUsed: 1}, nil
	}
	env := newInformedTestEnv(t, 3, 2, nil, exec)
	for name, dag := range map[string]*DependencyDAG{
		"nil":          nil,
		"too short":    dagOf(nil, nil),
		"too long":     dagOf(nil, nil, nil, nil),
		"forward edge": dagOf([]uint32{1}, nil, nil),
		"unsorted":     dagOf(nil, nil, []uint32{1, 0}),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := newInformedExecutor(Config{Workers: 2}, env.runtime, dag)
			var dagErr *DependencyDAGError
			require.ErrorAs(t, err, &dagErr)
			require.Equal(t, "parse", dagErr.Stage)
		})
	}
}

// testBlockSTMRuntimeBuilder is the minimal RuntimeBuilder the factory needs:
// it hands out the env's runtime for NewBlockSTMRuntime.
type testBlockSTMRuntimeBuilder struct{ runtime *Runtime }

func (b testBlockSTMRuntimeBuilder) NewLastWriterWinsRuntime() (*Runtime, error) {
	return nil, errors.New("not supported")
}
func (b testBlockSTMRuntimeBuilder) NewMVCCRuntime() (*Runtime, error) {
	return nil, errors.New("not supported")
}
func (b testBlockSTMRuntimeBuilder) NewBlockSTMRuntime() (*Runtime, error) { return b.runtime, nil }

func TestInformedExecutorFactoryConsumesInstalledDAG(t *testing.T) {
	addr := common.HexToAddress("0x4000000000000000000000000000000000000003")
	exec := func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
		txState.SetNonce(addr, txState.GetNonce(addr)+1)
		return &ExecutionResult{GasUsed: 1}, nil
	}
	env := newInformedTestEnv(t, 2, 2, nil, exec)
	builder := testBlockSTMRuntimeBuilder{runtime: env.runtime}

	// Nothing installed: a parse-stage DAG error, nothing consumed.
	prev := SetCurrentDependencyDAG(nil)
	defer SetCurrentDependencyDAG(prev)
	_, err := NewInformedExecutorFactory(Config{Workers: 2}, builder)
	var dagErr *DependencyDAGError
	require.ErrorAs(t, err, &dagErr)
	require.Equal(t, "parse", dagErr.Stage)

	// Installed once, consumed once.
	dag := dagOf(nil, []uint32{0})
	require.Nil(t, SetCurrentDependencyDAG(dag))
	require.Same(t, dag, SetCurrentDependencyDAG(dag), "Set returns the previously installed DAG")
	ex, err := NewInformedExecutorFactory(Config{Workers: 2}, builder)
	require.NoError(t, err)
	require.IsType(t, &InformedExecutor{}, ex)
	require.Nil(t, currentDependencyDAG.Load(), "the factory pops the installed DAG")
	_, err = NewInformedExecutorFactory(Config{Workers: 2}, builder)
	require.ErrorAs(t, err, &dagErr)

	res, err := ex.Run(context.Background())
	require.NoError(t, err)
	require.Len(t, res.Receipts, 2)
	require.Equal(t, uint64(2), env.statedb.GetNonce(addr))
}

func TestInformedExecutorExecutionErrorFailsBlock(t *testing.T) {
	boom := errors.New("boom")
	t.Run("consensus error in the result", func(t *testing.T) {
		exec := func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
			if txIndex == 1 {
				return &ExecutionResult{Err: boom}, nil
			}
			return &ExecutionResult{GasUsed: 1}, nil
		}
		env := newInformedTestEnv(t, 3, 2, nil, exec)
		ex, err := newInformedExecutor(Config{Workers: 2}, env.runtime, dagOf(nil, nil, nil))
		require.NoError(t, err)
		_, err = ex.Run(context.Background())
		var txErr *TxIndexedError
		require.ErrorAs(t, err, &txErr)
		require.Equal(t, 1, txErr.Index)
		require.ErrorIs(t, err, boom)
	})
	t.Run("executor error", func(t *testing.T) {
		exec := func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
			if txIndex == 2 {
				return nil, boom
			}
			return &ExecutionResult{GasUsed: 1}, nil
		}
		env := newInformedTestEnv(t, 3, 2, nil, exec)
		ex, err := newInformedExecutor(Config{Workers: 2}, env.runtime, dagOf(nil, []uint32{0}, []uint32{1}))
		require.NoError(t, err)
		_, err = ex.Run(context.Background())
		var txErr *TxIndexedError
		require.ErrorAs(t, err, &txErr)
		require.Equal(t, 2, txErr.Index)
		require.ErrorIs(t, err, boom)
	})
}

func TestInformedExecutorEnforcesBlockGasLimitAtFinalization(t *testing.T) {
	exec := func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
		return &ExecutionResult{GasUsed: 60_000_000}, nil
	}
	env := newInformedTestEnv(t, 2, 2, nil, exec) // block gas limit 100_000_000
	ex, err := newInformedExecutor(Config{Workers: 2}, env.runtime, dagOf(nil, nil))
	require.NoError(t, err)
	_, err = ex.Run(context.Background())
	var txErr *TxIndexedError
	require.ErrorAs(t, err, &txErr)
	require.Equal(t, 1, txErr.Index)
	require.ErrorContains(t, err, "exceeds block gas limit")
}

func TestInformedExecutorCancelledContext(t *testing.T) {
	t.Run("before start", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		exec := func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
			return &ExecutionResult{GasUsed: 1}, nil
		}
		env := newInformedTestEnv(t, 3, 2, nil, exec)
		ex, err := newInformedExecutor(Config{Workers: 2}, env.runtime, dagOf(nil, nil, nil))
		require.NoError(t, err)
		_, err = ex.Run(ctx)
		require.ErrorIs(t, err, context.Canceled)
	})
	t.Run("mid block while other workers wait", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		// A chain: while tx0 runs, the other worker idles in next(). tx0
		// cancels the context and returns normally; the block must report
		// the cancellation, not an unfinished schedule.
		exec := func(ctx context.Context, workerID, txIndex int, txState parallel.TxnState) (*ExecutionResult, error) {
			if txIndex == 0 {
				time.Sleep(20 * time.Millisecond)
				cancel()
			}
			return &ExecutionResult{GasUsed: 1}, nil
		}
		env := newInformedTestEnv(t, 3, 2, nil, exec)
		ex, err := newInformedExecutor(Config{Workers: 2}, env.runtime, dagOf(nil, []uint32{0}, []uint32{1}))
		require.NoError(t, err)
		_, err = ex.Run(ctx)
		require.ErrorIs(t, err, context.Canceled)
	})
}

// TestInformedSchedulerOrdering drives the scheduler directly with several
// workers over synthetic DAGs and checks the two scheduling invariants: a
// transaction is handed out only after every predecessor finished, and
// exactly once.
func TestInformedSchedulerOrdering(t *testing.T) {
	chain := make([][]uint32, 16)
	for i := 1; i < len(chain); i++ {
		chain[i] = []uint32{uint32(i - 1)}
	}
	fanOut := make([][]uint32, 16)
	for i := 1; i < len(fanOut); i++ {
		fanOut[i] = []uint32{0}
	}
	fanIn := make([][]uint32, 16)
	for i := 0; i < 15; i++ {
		fanIn[15] = append(fanIn[15], uint32(i))
	}
	cases := map[string][][]uint32{
		"empty":          {},
		"independent":    make([][]uint32, 16),
		"chain":          chain,
		"fan out":        fanOut,
		"fan in":         fanIn,
		"diamond":        {nil, {0}, {0}, {1, 2}},
		"dense diamond":  {nil, {0}, {0, 1}, {0, 1, 2}},
		"two components": {nil, {0}, nil, {2}, {0}, {1, 3}},
	}
	for name, preds := range cases {
		t.Run(name, func(t *testing.T) {
			dag := dagOf(preds...)
			s, err := newInformedScheduler(dag, len(preds))
			require.NoError(t, err)
			guard := newOrderGuard(dag)
			const workers = 4
			var wg sync.WaitGroup
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						tx, ok := s.next(context.Background())
						if !ok {
							return
						}
						guard.enter(tx)
						guard.leave(tx)
						s.finish(tx)
					}
				}()
			}
			wg.Wait()
			guard.check(t)
			require.True(t, s.done())
			require.Equal(t, int64(len(preds)), s.executed.Load())
		})
	}
}

// TestInformedSchedulerStallsWhileBlocked pins the stall accounting: a worker
// asking for a task while the only remaining transaction waits on an
// unfinished predecessor counts one stall, then gets the transaction as soon
// as the predecessor finishes.
func TestInformedSchedulerStallsWhileBlocked(t *testing.T) {
	s, err := newInformedScheduler(dagOf(nil, []uint32{0}), 2)
	require.NoError(t, err)
	tx, ok := s.next(context.Background())
	require.True(t, ok)
	require.Equal(t, 0, tx)

	got := make(chan int, 1)
	go func() {
		tx, ok := s.next(context.Background())
		require.True(t, ok)
		got <- tx
	}()
	require.Eventually(t, func() bool { return s.stalls.Load() == 1 }, time.Second, time.Millisecond)
	select {
	case tx := <-got:
		t.Fatalf("tx %d handed out before its predecessor finished", tx)
	default:
	}
	s.finish(0)
	require.Equal(t, 1, <-got)
	require.Equal(t, int64(1), s.stalls.Load(), "one wait is one stall however long it lasts")
	s.finish(1)
	require.True(t, s.done())
}

func TestInformedSchedulerStopsOnRequest(t *testing.T) {
	s, err := newInformedScheduler(dagOf(nil, []uint32{0}), 2)
	require.NoError(t, err)
	tx, ok := s.next(context.Background())
	require.True(t, ok)
	require.Equal(t, 0, tx)
	// tx 1 is not ready and tx 0 never finishes: stop must break the wait,
	// for a waiter already blocked and for later calls alike.
	waiting := make(chan bool, 1)
	go func() {
		_, ok := s.next(context.Background())
		waiting <- ok
	}()
	require.Eventually(t, func() bool { return s.stalls.Load() == 1 }, time.Second, time.Millisecond)
	s.stop()
	require.False(t, <-waiting)
	_, ok = s.next(context.Background())
	require.False(t, ok)
	require.False(t, s.done())
}

func TestInformedSchedulerCancelledContextBreaksWait(t *testing.T) {
	s, err := newInformedScheduler(dagOf(nil, []uint32{0}), 2)
	require.NoError(t, err)
	_, ok := s.next(context.Background())
	require.True(t, ok)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, ok = s.next(ctx)
	require.False(t, ok)
}
