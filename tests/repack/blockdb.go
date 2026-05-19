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
	// WriteBlock writes a single emitted block. If schedule is non-nil the
	// schedule is written alongside the block in the same batch so block and
	// schedule for the same height are not split by a flush.
	WriteBlock(block *types.Block, schedule *blockexecutor.Schedule) error
	Close() error
}

// LevelDBBlockWriter streams emitted repacked blocks (and optional schedules)
// into a height-keyed LevelDB. The schedule lives at
// reexecute.ScheduleKey(height) in the same DB as the block at
// reexecute.BlockKey(height) — see tests/reexecute/schedule.go for the key
// layout, encoding format, and the readers that consume it.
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

// WriteBlock appends a single emitted block (and, if supplied, its schedule)
// to the destination batch. Block and schedule are added before the size-based
// flush check so a crash cannot split the pair across batches.
func (w *LevelDBBlockWriter) WriteBlock(block *types.Block, schedule *blockexecutor.Schedule) error {
	if block == nil {
		return fmt.Errorf("nil block")
	}
	encoded, err := rlp.EncodeToBytes(block)
	if err != nil {
		return fmt.Errorf("encode block %d: %w", block.NumberU64(), err)
	}
	if err := w.batch.Put(reexecute.BlockKey(block.NumberU64()), encoded); err != nil {
		return fmt.Errorf("batch put block %d: %w", block.NumberU64(), err)
	}
	if schedule != nil {
		schedulePayload, err := reexecute.EncodeSchedule(schedule)
		if err != nil {
			return fmt.Errorf("encode schedule %d: %w", block.NumberU64(), err)
		}
		if err := w.batch.Put(reexecute.ScheduleKey(block.NumberU64()), schedulePayload); err != nil {
			return fmt.Errorf("batch put schedule %d: %w", block.NumberU64(), err)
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
