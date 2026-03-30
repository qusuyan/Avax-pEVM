package repack

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/ava-labs/avalanchego/database"
	"github.com/ava-labs/avalanchego/database/leveldb"
	"github.com/ava-labs/avalanchego/tests/reexecute"
	"github.com/ava-labs/avalanchego/utils/logging"
	"github.com/ava-labs/avalanchego/utils/units"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/rlp"
)

type BlockWriter interface {
	WriteBlock(block *types.Block) error
	Close() error
}

// LevelDBBlockWriter streams emitted repacked blocks into a height-keyed LevelDB.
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

// WriteBlock appends a single emitted block to the destination batch.
func (w *LevelDBBlockWriter) WriteBlock(block *types.Block) error {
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
