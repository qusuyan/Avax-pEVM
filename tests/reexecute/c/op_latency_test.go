// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package main

import (
	"encoding/csv"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/core/vm/runtime"
	"github.com/ava-labs/libevm/params"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/ava-labs/avalanchego/utils/logging"
)

type opLatencyTxRowsTotal struct {
	count   uint64
	netMean float64
}

// readOpLatencyTxRows reads the per-transaction rows file at path, which must
// hold blocks numbered from zero to blocks-1, each of transactions indexed from
// zero, and returns the totals of its rows, keyed by name and gas.
func readOpLatencyTxRows(t *testing.T, path string, blocks uint64) map[struct{ op, gas string }]opLatencyTxRowsTotal {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	recs, err := csv.NewReader(f).ReadAll()
	require.NoError(t, err)
	require.Equal(t, strings.Split(strings.TrimSuffix(opLatencyCSVHeader, "\n"), ","), recs[0])

	num := func(s string) uint64 {
		v, err := strconv.ParseUint(s, 10, 64)
		require.NoError(t, err)
		return v
	}
	float := func(s string) float64 {
		v, err := strconv.ParseFloat(s, 64)
		require.NoError(t, err)
		return v
	}
	type sum struct {
		count uint64
		nanos float64
	}
	sums := make(map[struct{ op, gas string }]*sum)
	var block, index uint64
	for _, rec := range recs[1:] {
		b, i := num(rec[0]), num(rec[1])
		switch {
		case b == block+1 && i == 0:
			block, index = b, 0
		case b == block && i == index+1:
			index = i
		default:
			require.Equal(t, [2]uint64{block, index}, [2]uint64{b, i}, "transactions in order")
		}
		count, nanos, sumSq := num(rec[4]), float(rec[5]), float(rec[6])
		// By the Cauchy–Schwarz inequality, up to the rounding to hundredths.
		require.LessOrEqual(t, math.Abs(nanos), math.Sqrt(sumSq*float64(count))+0.01*float64(count)+0.01)
		k := struct{ op, gas string }{rec[2], rec[3]}
		if sums[k] == nil {
			sums[k] = new(sum)
		}
		sums[k].count += count
		sums[k].nanos += nanos
	}
	require.Equal(t, blocks-1, block, "last block")

	totals := make(map[struct{ op, gas string }]opLatencyTxRowsTotal)
	for k, s := range sums {
		totals[k] = opLatencyTxRowsTotal{count: s.count, netMean: s.nanos / float64(s.count)}
	}
	return totals
}

func TestOpLatencyReport(t *testing.T) {
	require := require.New(t)

	// PUSH1 1; PUSH1 2; ADD; POP; STOP
	code := []byte{
		byte(vm.PUSH1), 1,
		byte(vm.PUSH1), 2,
		byte(vm.ADD),
		byte(vm.POP),
		byte(vm.STOP),
	}
	// Deploy the code at runtime's contract address, and fill in cfg, before
	// profiling starts.
	cfg := new(runtime.Config)
	_, _, err := runtime.Execute(code, nil, cfg)
	require.NoError(err)
	evm := runtime.NewEnv(cfg)
	applyTx := func(to common.Address, input []byte) {
		tx := evm.BeginOpLatencyTx()
		_, _, err := evm.Call(vm.AccountRef(cfg.Origin), to, input, cfg.GasLimit, new(uint256.Int))
		require.NoError(err)
		tx.End(params.TxGas, 0)
	}
	// PUSH1 10; PUSH1 0; RETURN returns 10 bytes of zeroed memory as the code
	// of the contract, expanding memory by one word.
	initCode := []byte{
		byte(vm.PUSH1), 10,
		byte(vm.PUSH1), 0,
		byte(vm.RETURN),
	}
	const codeSize = 10
	applyOutOfGas := func(to common.Address, input []byte, gas uint64) {
		tx := evm.BeginOpLatencyTx()
		_, _, err := evm.Call(vm.AccountRef(cfg.Origin), to, input, gas, new(uint256.Int))
		require.ErrorIs(err, vm.ErrOutOfGas)
		tx.End(params.TxGas, 0)
	}
	applyCreate := func() {
		tx := evm.BeginOpLatencyTx()
		_, _, _, err := evm.Create(vm.AccountRef(cfg.Origin), initCode, cfg.GasLimit, new(uint256.Int))
		require.NoError(err)
		tx.End(params.TxGasContractCreation, 0)
	}
	// The identity precompile is given enough input to copy that its runs are
	// clearly slower than a clock read.
	var (
		identity      = common.BytesToAddress([]byte{4})
		identityInput = make([]byte, 4096)
		identityGas   = params.IdentityBaseGas + params.IdentityPerWordGas*uint64(len(identityInput)/32)
	)

	// The directory does not exist yet and must be created.
	path := filepath.Join(t.TempDir(), "nested", "op_latency.csv")
	stop, afterBlock, err := startOpLatencyProfiling(logging.NoLog{}, path)
	require.NoError(err)
	t.Cleanup(func() {
		vm.SetOpLatencyProfiling(false)
		vm.SetOpLatencyClockReadNanos(0)
		vm.ResetOpLatencyTxRows()
	})
	require.True(vm.OpLatencyProfilingEnabled())

	// Every run is a block, and the transactions after the runs a block that
	// does not finish. collect keeps the rows of the transaction just applied.
	var (
		block uint64
		index int
	)
	collect := func() *vm.OpLatencyTxRows {
		rows := evm.TakeOpLatencyTxRows()
		require.NotNil(rows)
		vm.CollectOpLatencyTxRows(block, index, rows)
		index++
		return rows
	}

	const runs = 5
	for i := 0; i < runs; i++ {
		block, index = uint64(i), 0
		// As a parallel executor's task would apply it.
		task := evm.BeginOpLatencyTask()
		applyTx(common.BytesToAddress([]byte("contract")), nil)
		task.End(vm.OpLatencyValidateTask, 1, collect())
		// A call to a precompile runs no code, and the precompile's run is
		// reported on its own.
		applyTx(identity, identityInput)
		collect()
		// So is storing the code of a created contract.
		applyCreate()
		collect()
		require.NoError(afterBlock())
	}
	block, index = runs, 0
	// Like a plain transfer, a call to an account without code runs none.
	applyTx(common.Address{'e', 'o', 'a'}, nil)
	collect()
	// A precompile that is supplied with too little gas does not run.
	applyOutOfGas(identity, identityInput, identityGas-1)
	collect()
	// Nor does a CALL that cannot pay for itself: six PUSH1 and a GAS leave
	// 50 gas for it.
	starved := common.BytesToAddress([]byte("starved"))
	cfg.State.SetCode(starved, []byte{
		byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0,
		byte(vm.GAS), byte(vm.CALL),
	})
	applyOutOfGas(starved, nil, 6*3+2+50)
	collect()

	require.NoError(stop())
	require.False(vm.OpLatencyProfilingEnabled())

	// Every row, summed over the transactions of every block.
	totals := readOpLatencyTxRows(t, path, runs+1)
	type key struct{ op, gas string }
	counts := make(map[key]string)
	for k, total := range totals {
		counts[key(k)] = strconv.FormatUint(total.count, 10)
		if strings.Contains(k.op, "OOG") {
			// Finding out that a call cannot pay for itself can take no
			// longer than the clock reads subtracted.
			continue
		}
		// Still positive net of the clock reads.
		require.Positivef(total.netMean, "%s at gas %s", k.op, k.gas)
	}
	require.Equal(map[key]string{
		// Two in the contract's code and two in the init code in each run, and
		// six in the starved contract's code.
		{"PUSH1", "3"}:     strconv.Itoa(4*runs + 6),
		{"GAS", "2"}:       "1",
		{"CALL_OOG", "50"}: "1",
		{"ADD", "3"}:       strconv.Itoa(runs),
		{"POP", "2"}:       strconv.Itoa(runs),
		{"STOP", "0"}:      strconv.Itoa(runs),
		{"RETURN", "3"}:    strconv.Itoa(runs),
		{"PRECOMPILE_" + identity.Hex(), strconv.FormatUint(identityGas, 10)}:       strconv.Itoa(runs),
		{"PRECOMPILE_OOG_" + identity.Hex(), strconv.FormatUint(identityGas-1, 10)}: "1",
		{"CODE_DEPOSIT", strconv.FormatUint(codeSize*params.CreateDataGas, 10)}:     strconv.Itoa(runs),
		{"TX_NO_CODE", "21000"}: strconv.Itoa(runs + 2),
		{"TX_CODE", "21000"}:    strconv.Itoa(runs + 1),
		{"TX_CODE", "53000"}:    strconv.Itoa(runs),
		{"VALIDATE_TASK", "1"}:  strconv.Itoa(runs),
	}, counts)
}

func TestOpLatencyCSVWriter(t *testing.T) {
	var out strings.Builder
	w, err := newOpLatencyCSVWriter(&out)
	require.NoError(t, err)
	precompile := common.BytesToAddress([]byte{4})
	require.NoError(t, w.writeBlock([]vm.OpLatencyBlockTx{
		{Block: 12, Index: 0, Rows: &vm.OpLatencyTxRows{
			Samples: []vm.OpLatencyTxRowSample{
				{Row: vm.OpLatencyRow{Kind: vm.OpLatencyTxRow, Flag: true, Gas: 20_500}, Count: 1, Nanos: 900.5, SumSq: 810_900.25},
				{Row: vm.OpLatencyRow{Kind: vm.OpLatencyInstructionRow, Op: vm.SLOAD, Gas: 2100}, Count: 2, Nanos: -3, SumSq: 500.5},
			},
			UntimedGas: 500,
		}},
		{Block: 12, Index: 1, Rows: &vm.OpLatencyTxRows{
			Samples: []vm.OpLatencyTxRowSample{
				{Row: vm.OpLatencyRow{Kind: vm.OpLatencyPrecompileRow, Flag: true, Addr: precompile, Gas: 15}, Count: 1, Nanos: 7, SumSq: 49},
			},
		}},
	}))
	require.NoError(t, w.writeBlock(nil))
	require.NoError(t, w.writeBlock([]vm.OpLatencyBlockTx{
		{Block: 13, Index: 0, Rows: &vm.OpLatencyTxRows{
			Samples: []vm.OpLatencyTxRowSample{
				{Row: vm.OpLatencyRow{Kind: vm.OpLatencyInstructionRow, Op: vm.SLOAD, Gas: 2100}, Count: 1, Nanos: 1e7, SumSq: 1e14},
				{Row: vm.OpLatencyRow{Kind: vm.OpLatencyInstructionRow, Op: vm.ADD, Gas: 3}, Count: 3, Nanos: 3*12 - 4*16.61234, SumSq: 0.1 + 0.2},
				{Row: vm.OpLatencyRow{Kind: vm.OpLatencyInstructionRow, Op: vm.POP, Gas: 2}, Count: 1, Nanos: 0.006, SumSq: 0.004},
			},
		}},
	}))
	require.Equal(t, opLatencyCSVHeader+
		"12,0,TX_CODE,20500,1,900.5,810900.25\n"+
		"12,0,SLOAD,2100,2,-3,500.5\n"+
		"12,1,PRECOMPILE_OOG_"+precompile.Hex()+",15,1,7,49\n"+
		"13,0,SLOAD,2100,1,10000000,100000000000000\n"+
		"13,0,ADD,3,3,-30.45,0.3\n"+
		"13,0,POP,2,1,0.01,0\n", out.String())

	for row, name := range map[vm.OpLatencyRow]string{
		{Kind: vm.OpLatencyInstructionRow, Op: vm.ADD}:              "ADD",
		{Kind: vm.OpLatencyCallOutOfGasRow, Op: vm.CALL}:            "CALL_OOG",
		{Kind: vm.OpLatencyCreateCollisionRow, Op: vm.CREATE2}:      "CREATE2_COLLISION",
		{Kind: vm.OpLatencyPrecompileRow, Addr: precompile}:         "PRECOMPILE_" + precompile.Hex(),
		{Kind: vm.OpLatencyCodeDepositRow}:                          "CODE_DEPOSIT",
		{Kind: vm.OpLatencyTxRow}:                                   "TX_NO_CODE",
		{Kind: vm.OpLatencyTaskRow, Task: vm.OpLatencyExecuteTask}:  "EXECUTE_TASK",
		{Kind: vm.OpLatencyTaskRow, Task: vm.OpLatencyValidateTask}: "VALIDATE_TASK",
	} {
		require.Equal(t, name, opLatencyRowName(row))
	}
}

func TestOpLatencyClockRead(t *testing.T) {
	// The cost of a clock read is the mean of a few measurements, and samples
	// are recorded net of it from the start.
	measured := 0.0
	opLatencyClockOverhead = func() float64 {
		measured += 10
		return measured
	}
	t.Cleanup(func() {
		opLatencyClockOverhead = vm.OpLatencyClockOverhead
		vm.SetOpLatencyProfiling(false)
		vm.SetOpLatencyClockReadNanos(0)
		vm.ResetOpLatencyTxRows()
	})
	stop, _, err := startOpLatencyProfiling(logging.NoLog{}, filepath.Join(t.TempDir(), "op_latency.csv"))
	require.NoError(t, err)
	require.Equal(t, 30.0, vm.OpLatencyClockReadNanos(), "the mean of 10, 20, 30, 40 and 50")
	require.NoError(t, stop())
}
