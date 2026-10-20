package repack

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/ava-labs/avalanchego/database"
	"github.com/ava-labs/avalanchego/database/leveldb"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/avalanchego/tests/reexecute"
	"github.com/ava-labs/avalanchego/utils/logging"
	"github.com/ava-labs/avalanchego/utils/units"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/rlp"
)

type BlockWriter interface {
	// WriteBlock writes a single emitted block. If schedule (dag) is non-nil
	// the schedule (dependency DAG) is written alongside the block in the same
	// batch so the entries for one height are not split by a flush.
	WriteBlock(block *types.Block, schedule *blockexecutor.Schedule, dag *blockexecutor.DependencyDAG) error
	Close() error
}

// LevelDBBlockWriter streams emitted repacked blocks (and optional schedules
// and dependency DAGs) into a height-keyed LevelDB. The schedule lives at
// reexecute.ScheduleKey(height) and the DAG at reexecute.DAGKey(height) in
// the same DB as the block at reexecute.BlockKey(height) — see
// tests/reexecute/schedule.go and tests/reexecute/dag.go for the key layouts,
// encoding formats, and the readers that consume them.
type LevelDBBlockWriter struct {
	db    database.Database
	batch database.Batch
}

// NewLevelDBBlockWriter opens a destination LevelDB for repacked block output.
func NewLevelDBBlockWriter(destDir string) (*LevelDBBlockWriter, error) {
	db, err := leveldb.New(destDir, nil, logging.NoLog{}, prometheus.NewRegistry())
	if err != nil {
		return nil, fmt.Errorf("open destination leveldb: %w", err)
	}
	return &LevelDBBlockWriter{
		db:    db,
		batch: db.NewBatch(),
	}, nil
}

// WriteBlock appends a single emitted block (and, if supplied, its schedule
// and dependency DAG) to the destination batch. Everything is validated and
// encoded before the first Put, so a rejected schedule or DAG leaves the
// batch untouched, and all entries are added before the size-based flush
// check so a crash cannot split them across batches.
func (w *LevelDBBlockWriter) WriteBlock(block *types.Block, schedule *blockexecutor.Schedule, dag *blockexecutor.DependencyDAG) error {
	if block == nil {
		return fmt.Errorf("nil block")
	}
	height := block.NumberU64()
	encoded, err := rlp.EncodeToBytes(block)
	if err != nil {
		return fmt.Errorf("encode block %d: %w", height, err)
	}
	var schedulePayload, dagPayload []byte
	if schedule != nil {
		if schedulePayload, err = reexecute.EncodeSchedule(schedule); err != nil {
			return fmt.Errorf("encode schedule %d: %w", height, err)
		}
	}
	if dag != nil {
		if err := dag.ValidateForBlock(block.Transactions().Len()); err != nil {
			return fmt.Errorf("dependency DAG for block %d: %w", height, err)
		}
		if dagPayload, err = reexecute.EncodeDependencyDAG(dag); err != nil {
			return fmt.Errorf("encode dependency DAG %d: %w", height, err)
		}
	}
	if err := w.batch.Put(reexecute.BlockKey(height), encoded); err != nil {
		return fmt.Errorf("batch put block %d: %w", height, err)
	}
	if schedulePayload != nil {
		if err := w.batch.Put(reexecute.ScheduleKey(height), schedulePayload); err != nil {
			return fmt.Errorf("batch put schedule %d: %w", height, err)
		}
	}
	if dagPayload != nil {
		if err := w.batch.Put(reexecute.DAGKey(height), dagPayload); err != nil {
			return fmt.Errorf("batch put dependency DAG %d: %w", height, err)
		}
	}
	if w.batch.Size() > 10*units.MiB {
		if err := w.batch.Write(); err != nil {
			return fmt.Errorf("write block batch: %w", err)
		}
		w.batch = w.db.NewBatch()
	}
	return nil
}

// Close flushes any remaining buffered blocks and closes the destination DB.
func (w *LevelDBBlockWriter) Close() error {
	if w == nil {
		return nil
	}
	if w.batch != nil {
		if err := w.batch.Write(); err != nil {
			_ = w.db.Close()
			return fmt.Errorf("write final block batch: %w", err)
		}
		w.batch = nil
	}
	if w.db != nil {
		return w.db.Close()
	}
	return nil
}
