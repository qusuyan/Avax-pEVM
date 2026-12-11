// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package reexecute

import (
	"fmt"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/libevm/rlp"
)

// scheduleKeyPrefix is the LevelDB key prefix used for prebuilt-schedule
// payloads emitted by schedule-producing repack policies. Schedules live at
// ScheduleKey(height) in the same LevelDB as the block at BlockKey(height);
// the two keyspaces do not collide.
//
// Layout note: block keys are 8 raw big-endian bytes whose first byte is
// 0x00 for any realistic height (< 2^56), while every schedule key starts
// with 's','c','h','/' (0x73 0x63 0x68 0x2f). All realistic block keys sort
// lexicographically before any schedule key, so an ascending block iterator
// bounded by endBlock never reaches schedule keys.
var scheduleKeyPrefix = []byte("sch/")

// ScheduleKey returns the LevelDB key under which the schedule for the
// block at the given height is stored. Used by both writers
// (tests/repack/blockdb.go) and readers (this package's
// CreateBlockChanFromLevelDB).
func ScheduleKey(height uint64) []byte {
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

// ScheduleEncodingVersion is the leading byte of every persisted schedule
// payload, so future additive changes can ride on the same key space without
// a database migration. Version 2 carries the schedule's ValidationGas;
// payloads of version 1 (scheduleEncodingVersionSingleGasValidation) are still
// read.
const ScheduleEncodingVersion byte = 0x02

// scheduleEncodingVersionSingleGasValidation is the version of payloads
// written before schedules carried their ValidationGas, when every validate
// task took 1 gas: the body is the RLP-encoded []txPlacementRLP alone.
const scheduleEncodingVersionSingleGasValidation byte = 0x01

// ScheduleWorkerIDLimit bounds the worker IDs that can appear in a persisted
// schedule. The deterministic executor packs (gas, workerID) into a uint64
// with a 16-bit worker-ID field (see deterministicVersionIndexShift in
// graft/coreth/core/parallel/blockexecutor/deterministic_executor.go); any
// schedule with a worker ID at or above this limit could not have been
// produced by a real executor run.
const ScheduleWorkerIDLimit = 1 << 16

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

// scheduleRLP is the RLP-encodable mirror of blockexecutor.Schedule: the body
// of a payload of ScheduleEncodingVersion.
type scheduleRLP struct {
	ValidationGas uint64
	Txs           []txPlacementRLP
}

// EncodeSchedule serializes a blockexecutor.Schedule to bytes suitable for
// storage at ScheduleKey(height). The on-disk format is a leading version
// byte (ScheduleEncodingVersion) followed by RLP-encoded scheduleRLP.
// Returns an error if any WorkerID is negative — the executor's TaskSlot
// uses signed int, but no valid placement should have workerID < 0.
func EncodeSchedule(schedule *blockexecutor.Schedule) ([]byte, error) {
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
	body, err := rlp.EncodeToBytes(scheduleRLP{ValidationGas: schedule.ValidationGas, Txs: encoded})
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, 1+len(body))
	out = append(out, ScheduleEncodingVersion)
	out = append(out, body...)
	return out, nil
}

// DecodeSchedule reverses EncodeSchedule. It returns an error if the version
// byte is unknown so future format changes can be detected by readers, and
// rejects any WorkerID at or above ScheduleWorkerIDLimit since the executor
// cannot pack such an ID into a worker position. A payload of version 1 was
// laid out for validate tasks of 1 gas, which its schedule's ValidationGas
// says.
func DecodeSchedule(raw []byte) (*blockexecutor.Schedule, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("empty schedule payload")
	}
	var encoded scheduleRLP
	switch raw[0] {
	case ScheduleEncodingVersion:
		if err := rlp.DecodeBytes(raw[1:], &encoded); err != nil {
			return nil, fmt.Errorf("decode schedule: %w", err)
		}
	case scheduleEncodingVersionSingleGasValidation:
		if err := rlp.DecodeBytes(raw[1:], &encoded.Txs); err != nil {
			return nil, fmt.Errorf("decode schedule: %w", err)
		}
		encoded.ValidationGas = 1
	default:
		return nil, fmt.Errorf("unsupported schedule encoding version 0x%02x", raw[0])
	}
	txs := make([]blockexecutor.TxPlacement, len(encoded.Txs))
	for i, p := range encoded.Txs {
		if p.Execute.WorkerID >= ScheduleWorkerIDLimit || p.Validate.WorkerID >= ScheduleWorkerIDLimit {
			return nil, fmt.Errorf("tx %d: worker ID exceeds packed-position limit %d: execute=%d validate=%d", i, ScheduleWorkerIDLimit, p.Execute.WorkerID, p.Validate.WorkerID)
		}
		txs[i] = blockexecutor.TxPlacement{
			Execute:  blockexecutor.TaskSlot{Gas: p.Execute.Gas, WorkerID: int(p.Execute.WorkerID)},
			Validate: blockexecutor.TaskSlot{Gas: p.Validate.Gas, WorkerID: int(p.Validate.WorkerID)},
		}
	}
	return &blockexecutor.Schedule{Txs: txs, ValidationGas: encoded.ValidationGas}, nil
}
