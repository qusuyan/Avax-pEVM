package blockexecutor

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/common"
)

// Per-task trace instrumentation (benchmarking only — disabled unless the
// env var below is set, in which case executors that support it attach one
// TaskTrace per task attempt to their RunResult and the state processor
// appends them to the CSV file named by the env var).
//
// The trace answers "how much gas does each task consume vs how long does it
// actually run", plus full start/end timelines, so scheduler pathologies
// (e.g. the deterministic BlockSTM least-gas gate pinning on zero-gas
// validations) can be diagnosed offline.
const taskTraceFileEnv = "CORETH_PARALLEL_TASK_TRACE_FILE"

// TaskTrace kinds.
const (
	TaskTraceKindExecute     = 'E'
	TaskTraceKindValidate    = 'V'
	TaskTraceKindFastForward = 'F'
)

// TaskTrace flags.
const (
	TaskTraceFlagOK      = "ok"      // task completed normally
	TaskTraceFlagBlocked = "blocked" // execution attempt read an estimate and was dropped
	TaskTraceFlagAbort   = "abort"   // validation failed and this worker won the abort
	TaskTraceFlagStale   = "stale"   // validation failed but the abort lost the incarnation race
	TaskTraceFlagFF      = "ff"      // fast-forward clock jump (no tx work)
)

// TaskTrace records a single task attempt (or fast-forward event) inside one
// block execution. Gas fields are worker gas-clock positions where the
// executor has a per-worker clock (deterministic BlockSTM); zero otherwise.
type TaskTrace struct {
	Worker      int
	Kind        byte // TaskTraceKind*
	TxIndex     int  // -1 for fast-forward events
	Incarnation uint32
	ClaimGas    uint64 // worker clock at claim (det-block-stm); FF: jump source
	EndGas      uint64 // worker clock after the task body, before the +1 bump; FF: jump target
	GasUsed     uint64 // consensus gas of the execution result (Execute only)
	Reads       uint64 // recorded read-set size validated (Validate, det-block-stm only)
	StartNs     int64  // task body start, relative to block execution start
	EndNs       int64  // task body end, relative to block execution start
	WaitNs      int64  // scheduler wait that preceded this task on this worker (a spin for the deterministic executors, a blocking wait for informed)
	Flag        string // TaskTraceFlag*

	// Execute-only workload features (populated by the det-block-stm executor
	// when tracing): what the attempt read and wrote, per its recorded
	// read/write sets, plus the transaction's input-data length.
	DataLen    int    // tx calldata length (0 for plain value transfers)
	ReadAccts  uint32 // distinct accounts with recorded reads
	ReadObjs   uint32 // recorded read objects (account fields + storage slots)
	CodeAccts  uint32 // distinct accounts whose code or code-hash was read
	WriteAccts uint32 // distinct accounts written
	WriteObjs  uint32 // written objects (account fields + storage slots)
}

// summarizeReadSet counts the recorded read set: distinct accounts, total
// read objects (fields + storage slots), and accounts whose code/code-hash
// was read (a proxy for the set of contracts whose code the tx touched).
func summarizeReadSet(rs *parallel.TxReadSet) (accts, objs, codeAccts uint32) {
	if rs == nil {
		return
	}
	rs.Range(func(_ common.Address, reads parallel.AccountReadSet) bool {
		accts++
		objs += uint32(reads.ObjectCount())
		if reads.HasObject(parallel.CodeKey()) || reads.HasObject(parallel.CodeHashKey()) {
			codeAccts++
		}
		return true
	})
	return
}

// summarizeWriteSet counts the write set: distinct accounts and written
// objects (fields + storage slots).
func summarizeWriteSet(ws *parallel.TxWriteSet) (accts, objs uint32) {
	if ws == nil {
		return
	}
	ws.Range(func(_ common.Address, w *parallel.AccountWriteSet) {
		accts++
		w.Range(func(_ parallel.AccountFieldKey, _ *parallel.StateObjectValue) bool {
			objs++
			return true
		})
	})
	return
}

// taskTracer collects TaskTrace entries with per-worker buffers so the hot
// path never contends: each worker appends only to its own slice, and the
// slices are merged once after all workers have exited.
type taskTracer struct {
	startNs  func() int64 // returns nanoseconds since block execution start
	bufs     [][]TaskTrace
}

// newTaskTracerIfEnabled returns nil when tracing is disabled, which callers
// use as the "off" fast path.
func newTaskTracerIfEnabled(workers, txCount int, startNs func() int64) *taskTracer {
	if os.Getenv(taskTraceFileEnv) == "" {
		return nil
	}
	bufs := make([][]TaskTrace, workers)
	perWorker := 4*txCount/workers + 16
	for i := range bufs {
		bufs[i] = make([]TaskTrace, 0, perWorker)
	}
	return &taskTracer{startNs: startNs, bufs: bufs}
}

func (t *taskTracer) add(workerID int, tr TaskTrace) {
	if t == nil {
		return
	}
	tr.Worker = workerID
	t.bufs[workerID] = append(t.bufs[workerID], tr)
}

// rel returns nanoseconds since block execution start.
func (t *taskTracer) rel() int64 {
	return t.startNs()
}

// merge flattens the per-worker buffers. Called after wg.Wait(), so no
// concurrent appends can race with it.
func (t *taskTracer) merge() []TaskTrace {
	if t == nil {
		return nil
	}
	total := 0
	for _, b := range t.bufs {
		total += len(b)
	}
	out := make([]TaskTrace, 0, total)
	for _, b := range t.bufs {
		out = append(out, b...)
	}
	return out
}

var (
	taskTraceOnce   sync.Once
	taskTraceMu     sync.Mutex
	taskTraceWriter *bufio.Writer
	taskTraceFile   *os.File
)

// WriteTaskTraces appends the given traces to the CSV file named by
// CORETH_PARALLEL_TASK_TRACE_FILE, tagging every row with blockNumber. The
// file is opened lazily on first use (append mode, header written only when
// the file starts empty, mirroring the per-block timing logger) and flushed
// after every block so results survive abnormal exit. No-op when the env var
// is unset or the traces slice is empty.
func WriteTaskTraces(blockNumber uint64, traces []TaskTrace) {
	if len(traces) == 0 {
		return
	}
	path := os.Getenv(taskTraceFileEnv)
	if path == "" {
		return
	}
	taskTraceOnce.Do(func() {
		if dir := filepath.Dir(path); dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				fmt.Fprintf(os.Stderr, "task trace: create dir: %v\n", err)
				return
			}
		}
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			fmt.Fprintf(os.Stderr, "task trace: open: %v\n", err)
			return
		}
		w := bufio.NewWriterSize(f, 1<<20)
		if st, err := f.Stat(); err == nil && st.Size() == 0 {
			fmt.Fprintln(w, "block_number,worker,kind,tx_index,incarnation,claim_gas,end_gas,gas_used,reads,start_ns,end_ns,wait_ns,flag,data_len,read_accts,read_objs,code_accts,write_accts,write_objs")
		}
		taskTraceFile = f
		taskTraceWriter = w
	})
	taskTraceMu.Lock()
	defer taskTraceMu.Unlock()
	if taskTraceWriter == nil {
		return
	}
	for i := range traces {
		tr := &traces[i]
		fmt.Fprintf(taskTraceWriter, "%d,%d,%c,%d,%d,%d,%d,%d,%d,%d,%d,%d,%s,%d,%d,%d,%d,%d,%d\n",
			blockNumber, tr.Worker, tr.Kind, tr.TxIndex, tr.Incarnation,
			tr.ClaimGas, tr.EndGas, tr.GasUsed, tr.Reads,
			tr.StartNs, tr.EndNs, tr.WaitNs, tr.Flag,
			tr.DataLen, tr.ReadAccts, tr.ReadObjs, tr.CodeAccts, tr.WriteAccts, tr.WriteObjs)
	}
	if err := taskTraceWriter.Flush(); err != nil {
		fmt.Fprintf(os.Stderr, "task trace: flush: %v\n", err)
	}
}
