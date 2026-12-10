// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package main

import (
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"

	"github.com/ava-labs/libevm/core/vm"
	"go.uber.org/zap"

	"github.com/ava-labs/avalanchego/utils/logging"
	"github.com/ava-labs/avalanchego/utils/perms"
)

// startOpLatencyProfiling measures the cost of a clock read, which every
// sample is recorded net of, resets and enables per-instruction latency
// profiling, which also times the other work of every transaction, and
// returns two functions:
//
//   - afterBlock writes, for every transaction collected since it was last
//     called, such as those of the block just executed, the samples of each
//     row that it recorded to path, as [opLatencyCSVWriter] does. Call it
//     after each block, outside the execution being profiled, so that the
//     writing overlaps none of it.
//   - stop stops profiling and writes any transactions not yet written, such
//     as those of a block that failed.
//
// Nothing is summarised here: every statistic of the rows can be computed from
// the file, as scripts/analysis/op_latency_breakdown.py does.
//
// The output file is created up front so that an unwritable path fails before
// the benchmark runs rather than after it.
func startOpLatencyProfiling(log logging.Logger, path string) (stop func() error, afterBlock func() error, _ error) {
	file, err := createOpLatencyFile(path)
	if err != nil {
		return nil, nil, err
	}
	w, err := newOpLatencyCSVWriter(file)
	if err != nil {
		_ = file.Close()
		return nil, nil, fmt.Errorf("write op latency output file: %w", err)
	}
	var txs, untimedTxs, untimedGas uint64
	afterBlock = func() error {
		collected := vm.TakeCollectedOpLatencyTxRows()
		err := w.writeBlock(collected)
		for _, tx := range collected {
			if g := tx.Rows.UntimedGas; g > 0 {
				untimedTxs++
				untimedGas += g
			}
			tx.Rows.Release()
		}
		if err != nil {
			return fmt.Errorf("write op latency output file: %w", err)
		}
		txs += uint64(len(collected))
		return nil
	}

	clockReadNanos := measureClockReadNanos()
	vm.SetOpLatencyClockReadNanos(clockReadNanos)
	vm.ResetOpLatencyTxRows()
	vm.SetOpLatencyProfiling(true)
	log.Info("per-instruction latency profiling enabled",
		zap.String("output-file", path),
		zap.Float64("clock-read-ns", clockReadNanos),
	)

	stop = func() error {
		vm.SetOpLatencyProfiling(false)
		// Any transactions of a block that did not finish.
		if err := afterBlock(); err != nil {
			_ = file.Close()
			return err
		}
		if err := file.Close(); err != nil {
			return fmt.Errorf("close op latency output file: %w", err)
		}
		if txs == 0 {
			// Only some executors collect the transactions' rows.
			log.Warn("no transaction was recorded: only the serial path and parallel-deterministic-prebuilt-delta record them")
		}
		// The intrinsic gas for verifying predicates, which no row counts.
		log.Info("per-instruction latency profile written",
			zap.String("output-file", path),
			zap.Uint64("txs", txs),
			zap.Uint64("txs-with-untimed-gas", untimedTxs),
			zap.Uint64("untimed-gas", untimedGas),
		)
		return nil
	}
	return stop, afterBlock, nil
}

// createOpLatencyFile creates, or truncates, the output file at path, and its
// directory.
func createOpLatencyFile(path string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(path), perms.ReadWriteExecute); err != nil {
		return nil, fmt.Errorf("create op latency output directory: %w", err)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perms.ReadWrite)
	if err != nil {
		return nil, fmt.Errorf("open op latency output file: %w", err)
	}
	return file, nil
}

// opLatencyClockOverhead measures the cost of one clock read; tests replace it.
var opLatencyClockOverhead = vm.OpLatencyClockOverhead

// measureClockReadNanos returns the cost of one read of the profiling clock,
// averaged over a few measurements. It is measured on the machine and in the
// process that produced the samples rather than assumed.
func measureClockReadNanos() float64 {
	const measurements = 5
	var total float64
	for i := 0; i < measurements; i++ {
		total += opLatencyClockOverhead()
	}
	return total / measurements
}

// An opLatencyCSVWriter writes the per-transaction rows of the profile as CSV,
// one line for each row of each transaction:
//
//	block,index,row,gas,count,nanos,sumsq
//
// giving the transaction's block number and index in the block, the row's name
// (see [opLatencyRowName]) and gas, and the row's samples in the transaction:
// how many, their total latency in nanoseconds and the sum of the squares of
// their latencies, net of measurement (see [vm.OpLatencyTxRowSample]), to a
// hundredth, far finer than the clock.
//
// Each block is written with a single write, so a file cut short by a killed
// process nearly always ends with a whole block. A write that is itself cut
// short, by a full disk say, can end anywhere: the analysis leaves out the
// cut line of a file that ends mid-line, and the transaction of its last whole
// line, but cannot tell a cut at a line ending from a whole file.
type opLatencyCSVWriter struct {
	w     io.Writer
	names map[vm.OpLatencyRow]string
	buf   []byte
}

const opLatencyCSVHeader = "block,index,row,gas,count,nanos,sumsq\n"

func newOpLatencyCSVWriter(w io.Writer) (*opLatencyCSVWriter, error) {
	if _, err := io.WriteString(w, opLatencyCSVHeader); err != nil {
		return nil, err
	}
	return &opLatencyCSVWriter{w: w, names: make(map[vm.OpLatencyRow]string)}, nil
}

// writeBlock writes the transactions, as [vm.TakeCollectedOpLatencyTxRows]
// returns them, with a single write. It does not release them.
func (w *opLatencyCSVWriter) writeBlock(txs []vm.OpLatencyBlockTx) error {
	b := w.buf[:0]
	for _, tx := range txs {
		for _, s := range tx.Rows.Samples {
			name, ok := w.names[s.Row]
			if !ok {
				name = opLatencyRowName(s.Row)
				w.names[s.Row] = name
			}
			b = strconv.AppendUint(b, tx.Block, 10)
			b = append(b, ',')
			b = strconv.AppendInt(b, int64(tx.Index), 10)
			b = append(b, ',')
			b = append(b, name...)
			b = append(b, ',')
			b = strconv.AppendUint(b, s.Row.Gas, 10)
			b = append(b, ',')
			b = strconv.AppendUint(b, s.Count, 10)
			b = append(b, ',')
			b = appendHundredths(b, s.Nanos)
			b = append(b, ',')
			b = appendHundredths(b, s.SumSq)
			b = append(b, '\n')
		}
	}
	w.buf = b
	if len(b) == 0 {
		return nil
	}
	_, err := w.w.Write(b)
	return err
}

// appendHundredths appends v rounded to a hundredth, in as few digits as that
// takes.
func appendHundredths(b []byte, v float64) []byte {
	return strconv.AppendFloat(b, math.Round(v*100)/100, 'f', -1, 64)
}

// opLatencyRowName names a row by what it times: an instruction's opcode, as
// in SLOAD; a call out of gas or creation collision by its opcode, as in
// CALL_OOG or CREATE2_COLLISION; a precompile by its address, as in
// PRECOMPILE_<address>, or PRECOMPILE_OOG_<address> for calls out of gas;
// CODE_DEPOSIT; TX_CODE and TX_NO_CODE, for transactions that did and did not
// run code; and EXECUTE_TASK and VALIDATE_TASK.
func opLatencyRowName(row vm.OpLatencyRow) string {
	switch row.Kind {
	case vm.OpLatencyCallOutOfGasRow:
		return row.Op.String() + "_OOG"
	case vm.OpLatencyCreateCollisionRow:
		return row.Op.String() + "_COLLISION"
	case vm.OpLatencyPrecompileRow:
		if row.Flag {
			return "PRECOMPILE_OOG_" + row.Addr.Hex()
		}
		return "PRECOMPILE_" + row.Addr.Hex()
	case vm.OpLatencyCodeDepositRow:
		return "CODE_DEPOSIT"
	case vm.OpLatencyTxRow:
		if row.Flag {
			return "TX_CODE"
		}
		return "TX_NO_CODE"
	case vm.OpLatencyTaskRow:
		if row.Task == vm.OpLatencyValidateTask {
			return "VALIDATE_TASK"
		}
		return "EXECUTE_TASK"
	default:
		return row.Op.String()
	}
}
