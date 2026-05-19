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

// scheduleKeyPrefix is the LevelDB key prefix used for schedules emitted by
// schedule-producing policies. The schedule lives at scheduleKey(height) in
// the same LevelDB as the block at reexecute.BlockKey(height); the two
// keyspaces do not collide.
//
// Layout note: block keys are 8 raw big-endian bytes whose first byte is
// 0x00 for any realistic height (< 2^56), while every schedule key starts
// with 's','c','h','/' (0x73 0x63 0x68 0x2f). All realistic block keys sort
// lexicographically before any schedule key, so an ascending block iterator
// bounded by endBlock never reaches schedule keys. A future schedule-aware
// reader can fetch by direct Get on scheduleKey(height).
var scheduleKeyPrefix = []byte("sch/")

func scheduleKey(height uint64) []byte {
	out := make([]byte, 0, len(scheduleKeyPrefix)+8)
	out = append(out, scheduleKeyPrefix...)
	out = append(out, encodeUint64BigEndian(height)...)
	return out
}

func encodeUint64BigEndian(v uint64) []byte {
	return []byte{
		byte(v >> 56),
		byte(v >> 48),
		byte(v >> 40),
		byte(v >> 32),
		byte(v >> 24),
		byte(v >> 16),
		byte(v >> 8),
		byte(v),
	}
}

// scheduleEncodingVersion is the leading byte of every persisted schedule
// payload, so future additive changes can ride on the same key space without
// a database migration.
const scheduleEncodingVersion byte = 0x01

// scheduleWorkerIDLimit bounds the worker IDs that can appear in a persisted
// schedule. The deterministic executor packs (gas, workerID) into a uint64
// with a 16-bit worker-ID field (see deterministicVersionIndexShift in
// graft/coreth/core/parallel/blockexecutor/deterministic_executor.go); any
// schedule with a worker ID at or above this limit could not have been
// produced by a real executor run.
const scheduleWorkerIDLimit = 1 << 16

// LevelDBBlockWriter streams emitted repacked blocks (and optional schedules)
// into a height-keyed LevelDB.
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
		schedulePayload, err := encodeSchedule(schedule)
		if err != nil {
			return fmt.Errorf("encode schedule %d: %w", block.NumberU64(), err)
		}
		if err := w.batch.Put(scheduleKey(block.NumberU64()), schedulePayload); err != nil {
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

// taskSlotRLP is the RLP-encodable mirror of blockexecutor.TaskSlot. The
// executor's TaskSlot uses a signed `int` for WorkerID which libevm/rlp does
// not encode natively; the on-disk shape uses uint32 instead.
type taskSlotRLP struct {
	Gas      uint64
	WorkerID uint32
}

type txPlacementRLP struct {
	Execute  taskSlotRLP
	Validate taskSlotRLP
}

func encodeSchedule(schedule *blockexecutor.Schedule) ([]byte, error) {
	if schedule == nil {
		return nil, fmt.Errorf("nil schedule")
	}
	encoded := make([]txPlacementRLP, len(schedule.Txs))
	for i, p := range schedule.Txs {
		if p.Execute.WorkerID < 0 || p.Validate.WorkerID < 0 {
			return nil, fmt.Errorf("negative WorkerID at tx %d: execute=%d validate=%d", i, p.Execute.WorkerID, p.Validate.WorkerID)
		}
		encoded[i] = txPlacementRLP{
			Execute:  taskSlotRLP{Gas: p.Execute.Gas, WorkerID: uint32(p.Execute.WorkerID)},
			Validate: taskSlotRLP{Gas: p.Validate.Gas, WorkerID: uint32(p.Validate.WorkerID)},
		}
	}
	body, err := rlp.EncodeToBytes(encoded)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, 1+len(body))
	out = append(out, scheduleEncodingVersion)
	out = append(out, body...)
	return out, nil
}

// decodeSchedule reverses encodeSchedule. It returns an error if the version
// byte is unknown so future format changes can be detected by readers.
func decodeSchedule(raw []byte) (*blockexecutor.Schedule, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("empty schedule payload")
	}
	if raw[0] != scheduleEncodingVersion {
		return nil, fmt.Errorf("unsupported schedule encoding version 0x%02x", raw[0])
	}
	var encoded []txPlacementRLP
	if err := rlp.DecodeBytes(raw[1:], &encoded); err != nil {
		return nil, fmt.Errorf("decode schedule: %w", err)
	}
	txs := make([]blockexecutor.TxPlacement, len(encoded))
	for i, p := range encoded {
		if p.Execute.WorkerID >= scheduleWorkerIDLimit || p.Validate.WorkerID >= scheduleWorkerIDLimit {
			return nil, fmt.Errorf("tx %d: worker ID exceeds packed-position limit %d: execute=%d validate=%d", i, scheduleWorkerIDLimit, p.Execute.WorkerID, p.Validate.WorkerID)
		}
		txs[i] = blockexecutor.TxPlacement{
			Execute:  blockexecutor.TaskSlot{Gas: p.Execute.Gas, WorkerID: int(p.Execute.WorkerID)},
			Validate: blockexecutor.TaskSlot{Gas: p.Validate.Gas, WorkerID: int(p.Validate.WorkerID)},
		}
	}
	return &blockexecutor.Schedule{Txs: txs}, nil
}
