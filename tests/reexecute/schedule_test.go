// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package reexecute

import (
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/libevm/rlp"
)

func TestScheduleRoundTrip(t *testing.T) {
	want := &blockexecutor.Schedule{
		ValidationGas: blockexecutor.ValidationClockGas,
		Txs: []blockexecutor.TxPlacement{
			{
				Execute:  blockexecutor.TaskSlot{Gas: 0, WorkerID: 0},
				Validate: blockexecutor.TaskSlot{Gas: 21, WorkerID: 0},
			},
			{
				Execute:  blockexecutor.TaskSlot{Gas: 0, WorkerID: 1},
				Validate: blockexecutor.TaskSlot{Gas: 22, WorkerID: 1},
			},
			{
				Execute:  blockexecutor.TaskSlot{Gas: 43, WorkerID: 0},
				Validate: blockexecutor.TaskSlot{Gas: 64, WorkerID: 1},
			},
		},
	}
	encoded, err := EncodeSchedule(want)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if len(encoded) == 0 || encoded[0] != ScheduleEncodingVersion {
		t.Fatalf("encoded payload missing version byte: got %x", encoded)
	}
	got, err := DecodeSchedule(encoded)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	requireSameSchedule(t, got, want)
}

func requireSameSchedule(t *testing.T, got, want *blockexecutor.Schedule) {
	t.Helper()
	if got.ValidationGas != want.ValidationGas {
		t.Fatalf("validation gas mismatch: want %d got %d", want.ValidationGas, got.ValidationGas)
	}
	if len(got.Txs) != len(want.Txs) {
		t.Fatalf("tx count mismatch: want %d got %d", len(want.Txs), len(got.Txs))
	}
	for i := range want.Txs {
		if got.Txs[i].Execute != want.Txs[i].Execute || got.Txs[i].Validate != want.Txs[i].Validate {
			t.Fatalf("tx %d mismatch: want %+v got %+v", i, want.Txs[i], got.Txs[i])
		}
	}
}

// A payload written before schedules carried their ValidationGas, version 1,
// still decodes, as a schedule laid out for 1-gas validate tasks.
func TestScheduleDecodesSingleGasValidationVersion(t *testing.T) {
	body, err := rlp.EncodeToBytes([]txPlacementRLP{
		{Execute: taskSlotRLP{Gas: 0, WorkerID: 0}, Validate: taskSlotRLP{Gas: 21, WorkerID: 0}},
		{Execute: taskSlotRLP{Gas: 22, WorkerID: 1}, Validate: taskSlotRLP{Gas: 43, WorkerID: 1}},
	})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	got, err := DecodeSchedule(append([]byte{0x01}, body...))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	requireSameSchedule(t, got, &blockexecutor.Schedule{
		ValidationGas: 1,
		Txs: []blockexecutor.TxPlacement{
			{Execute: blockexecutor.TaskSlot{Gas: 0, WorkerID: 0}, Validate: blockexecutor.TaskSlot{Gas: 21, WorkerID: 0}},
			{Execute: blockexecutor.TaskSlot{Gas: 22, WorkerID: 1}, Validate: blockexecutor.TaskSlot{Gas: 43, WorkerID: 1}},
		},
	})
}

func TestScheduleDecodeRejectsUnknownVersion(t *testing.T) {
	// Construct a payload with an unrecognized leading byte.
	bogus := []byte{0xFE, 0xC0}
	if _, err := DecodeSchedule(bogus); err == nil {
		t.Fatalf("expected decode to reject unknown version byte, got nil error")
	}
}

func TestScheduleDecodeRejectsEmptyPayload(t *testing.T) {
	if _, err := DecodeSchedule(nil); err == nil {
		t.Fatalf("expected decode to reject empty payload, got nil error")
	}
}

func TestScheduleEncodeRejectsNegativeWorkerID(t *testing.T) {
	bad := &blockexecutor.Schedule{
		Txs: []blockexecutor.TxPlacement{
			{
				Execute:  blockexecutor.TaskSlot{Gas: 0, WorkerID: -1},
				Validate: blockexecutor.TaskSlot{Gas: 1, WorkerID: 0},
			},
		},
	}
	if _, err := EncodeSchedule(bad); err == nil {
		t.Fatalf("expected encode to reject negative WorkerID, got nil error")
	}
}

func TestScheduleDecodeRejectsOversizedWorkerID(t *testing.T) {
	// WorkerID at the limit (= 1<<16) cannot be packed into the executor's
	// 16-bit worker-ID field. Encode a payload by hand-rolling the
	// underlying RLP shape and stamping the limit; DecodeSchedule must
	// reject.
	bad := &blockexecutor.Schedule{
		Txs: []blockexecutor.TxPlacement{
			{
				Execute:  blockexecutor.TaskSlot{Gas: 0, WorkerID: ScheduleWorkerIDLimit},
				Validate: blockexecutor.TaskSlot{Gas: 1, WorkerID: 0},
			},
		},
	}
	encoded, err := EncodeSchedule(bad)
	if err != nil {
		t.Fatalf("encode (we expect this to succeed; the limit is a decode-side guard): %v", err)
	}
	if _, err := DecodeSchedule(encoded); err == nil {
		t.Fatalf("expected decode to reject WorkerID >= %d, got nil error", ScheduleWorkerIDLimit)
	}
}

func TestScheduleKeyDistinguishableFromBlockKey(t *testing.T) {
	// Block keys are 8 raw big-endian bytes. Schedule keys must be at least
	// 12 bytes (4-byte prefix + 8-byte height) and lead with the 's' prefix
	// so block-key iterators can detect the boundary by key length.
	const h = uint64(42)
	got := ScheduleKey(h)
	if len(got) != 12 {
		t.Fatalf("expected schedule key length 12, got %d", len(got))
	}
	if string(got[:4]) != "sch/" {
		t.Fatalf("expected schedule key to start with %q, got %q", "sch/", got[:4])
	}
	// Tail must encode the height big-endian.
	want := []byte{0, 0, 0, 0, 0, 0, 0, byte(h)}
	for i, b := range want {
		if got[4+i] != b {
			t.Fatalf("expected schedule key tail %x, got %x", want, got[4:])
		}
	}
}
