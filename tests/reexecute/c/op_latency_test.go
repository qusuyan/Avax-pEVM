// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package main

import (
	"bytes"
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

var opLatencyCSVHeader = []string{"op", "gas", "count", "mean_ns", "stddev_ns", "cv", "mean_ns_per_gas", "log2_deviation"}

// In these tests every recorded mean is the intended latency plus
// testClockReadNanos for each clock read that it includes, as its Reads says.
const testClockReadNanos = 10

func TestWriteOpLatencyCSV(t *testing.T) {
	require := require.New(t)

	report := analyzeOpLatency(opLatencyStats{
		instructions: []vm.OpLatencyStat{
			{Op: vm.STOP, Gas: 0, Count: 2, Mean: 110, StdDev: 0.25, Reads: 1},
			{Op: vm.ADD, Gas: 2, Count: 10, Mean: 90, StdDev: 7, Reads: 1},
			{Op: vm.MUL, Gas: 5, Count: 4, Mean: 410, StdDev: 30, Reads: 1},
			{Op: vm.SLOAD, Gas: 100, Count: 4, Mean: 1010, StdDev: 8000, Reads: 1},
			{Op: vm.JUMPDEST, Gas: 1, Count: 3, Mean: 5, StdDev: 1.5, Reads: 1},
		},
		callsOutOfGas: []vm.OpLatencyStat{
			{Op: vm.CALL, Gas: 128, Count: 1, Mean: 80 + testClockReadNanos, Reads: 1},
		},
		createCollisions: []vm.OpLatencyStat{
			{Op: vm.CREATE2, Gas: 2_048_000, Count: 1, Mean: 160_000 + testClockReadNanos, Reads: 1},
		},
		precompiles: []vm.OpLatencyPrecompileStat{
			{Address: common.BytesToAddress([]byte{1}), Gas: 3000, Count: 2, Mean: 30_000 + testClockReadNanos, StdDev: 100, Reads: 1},
			{Address: common.BytesToAddress([]byte{1}), Gas: 64, OutOfGas: true, Count: 1, Mean: 80 + testClockReadNanos, Reads: 1},
		},
		codeDeposits: []vm.OpLatencyCodeDepositStat{
			{Gas: 2000, Count: 1, Mean: 160_000 + testClockReadNanos, Reads: 1},
		},
		txs: []vm.OpLatencyTxStat{
			{IntrinsicGas: 21_000, Count: 3, Mean: 105_000 + testClockReadNanos, StdDev: 5000, Reads: 1},
			{IntrinsicGas: 25_000, RanCode: true, Count: 2, Mean: 500_000 + 2*testClockReadNanos, Reads: 2},
			{IntrinsicGas: 53_000, RanCode: true, Count: 1, Mean: 15, Reads: 2},
		},
		tasks: []vm.OpLatencyTaskStat{
			{Kind: vm.OpLatencyExecuteTask, Gas: 1, Count: 5, Mean: 80 + testClockReadNanos, Reads: 1},
			{Kind: vm.OpLatencyValidateTask, Gas: 1, Count: 5, Mean: 640 + 3*testClockReadNanos, StdDev: 10, Reads: 3},
		},
	}, testClockReadNanos)

	// Of the 21 instructions that charged gas, ordered by latency per gas, the
	// middle one is an ADD: 3 at 0 ns/gas, 4 at 10, 10 at 40 and 4 at 80.
	require.NotNil(report.baseline)
	require.Equal(vm.ADD, report.baseline.Op)
	require.Equal(uint64(2), report.baseline.Gas)
	require.InDelta(40.0, report.baseline.perGas, 0)

	var out bytes.Buffer
	require.NoError(writeOpLatencyCSV(&out, report))
	rows, err := csv.NewReader(&out).ReadAll()
	require.NoError(err)
	require.Equal([][]string{
		opLatencyCSVHeader,
		// The clock reads are subtracted from the mean but not from the
		// standard deviation, and cv is the ratio of the two. An instruction
		// that charges no gas has no latency per gas.
		{"STOP", "0", "2", "100", "0.25", "0.0025", "", ""},
		// The baseline does not deviate from itself.
		{"ADD", "2", "10", "80", "7", "0.0875", "40", "0"},
		// Twice the baseline's latency per gas.
		{"MUL", "5", "4", "400", "30", "0.075", "80", "1"},
		// A quarter of the baseline's latency per gas.
		{"SLOAD", "100", "4", "1000", "8000", "8", "10", "-2"},
		// A mean below the clock reads is reported as zero, not as negative,
		// and has neither a logarithm nor a spread relative to it.
		{"JUMPDEST", "1", "3", "0", "1.5", "", "0", ""},
		// A call that could not pay for itself is compared with the gas it
		// burned: a 64th of the baseline's latency per gas.
		{"CALL_OOG", "128", "1", "80", "0", "0", "0.625", "-6"},
		// So is a creation that found its address taken, with the gas it was
		// charged and burned: a 512th.
		{"CREATE2_COLLISION", "2048000", "1", "160000", "0", "0", "0.078125", "-9"},
		// Precompile runs and code deposits are compared with the same
		// baseline, against the gas they consumed: a quarter and twice its
		// latency per gas.
		{"PRECOMPILE_0x0000000000000000000000000000000000000001", "3000", "2", "30000", "100", "0.0033333333333333335", "10", "-2"},
		// A call that ran out of gas is compared with the gas it burned.
		{"PRECOMPILE_OOG_0x0000000000000000000000000000000000000001", "64", "1", "80", "0", "0", "1.25", "-5"},
		{"CODE_DEPOSIT", "2000", "1", "160000", "0", "0", "80", "1"},
		// So are transactions, against their intrinsic gas: an eighth and half
		// of its latency per gas.
		{"TX_NO_CODE", "21000", "3", "105000", "5000", "0.047619047619047616", "5", "-3"},
		{"TX_CODE", "25000", "2", "500000", "0", "0", "20", "-1"},
		{"TX_CODE", "53000", "1", "0", "0", "", "0", ""},
		// So are parallel executor tasks, against the gas that the schedule
		// gives each: twice and 16 times its latency per gas.
		{"EXECUTE_TASK", "1", "5", "80", "0", "0", "80", "1"},
		{"VALIDATE_TASK", "1", "5", "640", "10", "0.015625", "640", "4"},
	}, rows)

	// The calls out of gas, collisions, precompile calls, code deposits and
	// transactions are not part of the instruction metrics. Time is split 200:800:1600:4000:0 and gas
	// 0:20:20:400:3 over the instruction rows. The rows with a larger share of
	// time than of gas exceed it by
	// 200/6600 + (800/6600 - 20/443) + (1600/6600 - 20/443).
	require.InDelta(0.303646, report.shareDistance, 1e-6)
}

func TestAnalyzeOpLatencySummary(t *testing.T) {
	// stat returns an entry whose latency net of the clock read is nanos.
	stat := func(op vm.OpCode, gas uint64, nanos float64) vm.OpLatencyStat {
		return vm.OpLatencyStat{Op: op, Gas: gas, Count: 1, Mean: nanos + testClockReadNanos, Reads: 1}
	}
	const tolerance = 1e-9

	t.Run("latency proportional to gas", func(t *testing.T) {
		require := require.New(t)
		report := analyzeOpLatency(opLatencyStats{instructions: []vm.OpLatencyStat{
			stat(vm.ADD, 1, 30),
			stat(vm.MUL, 2, 60),
			stat(vm.SLOAD, 4, 120),
		}}, testClockReadNanos)

		require.InDelta(0, report.shareDistance, tolerance)
		require.InDelta(1, report.logLogSlope, tolerance)
		require.InDelta(1, report.logLogR2, tolerance)
		require.InDelta(1, report.spearman, tolerance)
		require.InDelta(1, report.pearson, tolerance)
		require.InDelta(0, report.withinShare, tolerance)
		for i := range report.rows {
			deviation, ok := report.log2Deviation(&report.rows[i])
			require.True(ok)
			require.InDelta(0, deviation, tolerance)
		}
	})

	t.Run("latency grows with the square root of gas", func(t *testing.T) {
		require := require.New(t)
		report := analyzeOpLatency(opLatencyStats{instructions: []vm.OpLatencyStat{
			stat(vm.ADD, 1, 10),
			stat(vm.MUL, 4, 20),
			stat(vm.SLOAD, 16, 40),
		}}, testClockReadNanos)

		require.InDelta(0.5, report.logLogSlope, tolerance)
		require.InDelta(1, report.logLogR2, tolerance)
		// More gas still always means more time.
		require.InDelta(1, report.spearman, tolerance)
		require.Positive(report.shareDistance)

		// The median instruction is the baseline.
		require.Equal(vm.MUL, report.baseline.Op)
		cheap, ok := report.log2Deviation(&report.rows[0])
		require.True(ok)
		require.InDelta(1, cheap, tolerance)
		expensive, ok := report.log2Deviation(&report.rows[2])
		require.True(ok)
		require.InDelta(-1, expensive, tolerance)
	})

	t.Run("more gas means less time", func(t *testing.T) {
		require := require.New(t)
		report := analyzeOpLatency(opLatencyStats{instructions: []vm.OpLatencyStat{
			stat(vm.ADD, 1, 500),
			stat(vm.MUL, 2, 70),
			stat(vm.SLOAD, 4, 30),
		}}, testClockReadNanos)

		require.InDelta(-1, report.spearman, tolerance)
		require.Negative(report.logLogSlope)
	})

	t.Run("same gas takes different amounts of time", func(t *testing.T) {
		require := require.New(t)
		// Four instructions: two charged 1 gas that took 0ns and 20ns, and two
		// charged 3 gas that took 20ns and 40ns. Two values d either side of
		// their mean have a sample standard deviation of d*sqrt(2).
		spread := 10 * math.Sqrt2
		report := analyzeOpLatency(opLatencyStats{instructions: []vm.OpLatencyStat{
			{Op: vm.ADD, Gas: 1, Count: 2, Mean: 10 + testClockReadNanos, StdDev: spread, Reads: 1},
			{Op: vm.MUL, Gas: 3, Count: 2, Mean: 30 + testClockReadNanos, StdDev: spread, Reads: 1},
		}}, testClockReadNanos)

		// The means are exactly proportional to gas, which is all that the
		// row-level metrics see.
		require.InDelta(0, report.shareDistance, tolerance)
		require.InDelta(1, report.logLogSlope, tolerance)
		require.InDelta(1, report.spearman, tolerance)

		// Half of the variance in latency is between instructions charged the
		// same gas, which lowers the correlation over instructions to 1/sqrt(2).
		require.InDelta(0.5, report.withinShare, tolerance)
		require.InDelta(1/math.Sqrt2, report.pearson, tolerance)

		cv, ok := report.rows[0].coefficientOfVariation()
		require.True(ok)
		require.InDelta(math.Sqrt2, cv, tolerance)
	})

	t.Run("equal gas shares a rank", func(t *testing.T) {
		require.Equal(t, []float64{1.5, 3, 1.5, 4}, ranks([]float64{3, 5, 3, 9}))
	})

	t.Run("nothing charged gas", func(t *testing.T) {
		require := require.New(t)
		for _, stats := range [][]vm.OpLatencyStat{
			nil,
			{stat(vm.STOP, 0, 100)},
		} {
			report := analyzeOpLatency(opLatencyStats{instructions: stats}, testClockReadNanos)
			require.Nil(report.baseline)
			for _, metric := range []float64{
				report.shareDistance, report.logLogSlope, report.logLogR2, report.spearman, report.pearson, report.withinShare,
			} {
				require.True(math.IsNaN(metric))
			}

			var out bytes.Buffer
			require.NoError(writeOpLatencyCSV(&out, report))
			rows, err := csv.NewReader(&out).ReadAll()
			require.NoError(err)
			require.Len(rows, 1+len(stats))
			require.Equal(opLatencyCSVHeader, rows[0])
		}
	})
}

func TestAnalyzeOpLatencyTxs(t *testing.T) {
	const tolerance = 1e-9
	// The baseline is 1ns per gas.
	instructions := []vm.OpLatencyStat{{Op: vm.ADD, Gas: 2, Count: 1, Mean: 2 + testClockReadNanos, Reads: 1}}

	t.Run("summaries", func(t *testing.T) {
		require := require.New(t)
		report := analyzeOpLatency(opLatencyStats{
			instructions: instructions,
			txs: []vm.OpLatencyTxStat{
				{IntrinsicGas: 21_000, Count: 2, Mean: 21_000 + testClockReadNanos, StdDev: 2100, Reads: 1},
				{IntrinsicGas: 21_000, RanCode: true, Count: 2, Mean: 42_000 + 2*testClockReadNanos, StdDev: 4200, Reads: 2},
				{IntrinsicGas: 42_000, RanCode: true, Count: 4, Mean: 42_000 + 2*testClockReadNanos, Reads: 2},
			},
		}, testClockReadNanos)
		require.Len(report.txRows, 3)
		require.Len(report.txGroups, 3)
		all, noCode, code := report.txGroups[0], report.txGroups[1], report.txGroups[2]
		const (
			instructionNanos = 2.0
			instructionGas   = 2.0
			txNanos          = 2*21_000 + 2*42_000 + 4*42_000
			txGas            = 2*21_000 + 2*21_000 + 4*42_000
		)

		require.Equal("without code", noCode.name)
		require.Equal(uint64(2), noCode.count)
		require.InDelta(21_000, noCode.meanNanos, tolerance)
		require.InDelta(21_000, noCode.meanGas, tolerance)
		require.InDelta(1, noCode.perGas, tolerance)
		require.InDelta(0, noCode.log2Deviation, tolerance)
		require.InDelta(0.1, noCode.cv, tolerance)
		// Every one of them was charged the same gas.
		require.InDelta(1, noCode.withinShare, tolerance)
		require.InDelta(2*21_000/(instructionNanos+txNanos), noCode.timeShare, tolerance)
		require.InDelta(2*21_000/(instructionGas+txGas), noCode.gasShare, tolerance)

		require.Equal("with code", code.name)
		require.Equal(uint64(6), code.count)
		require.InDelta(42_000, code.meanNanos, tolerance)
		require.InDelta(35_000, code.meanGas, tolerance)
		require.InDelta(1.2, code.perGas, tolerance)
		require.InDelta(math.Log2(1.2), code.log2Deviation, tolerance)
		// Only the first row varies: its sum of squared deviations is 4200^2,
		// over 5 degrees of freedom.
		require.InDelta(4200/math.Sqrt(5)/42_000, code.cv, tolerance)
		// Both gases took 42us on average.
		require.InDelta(1, code.withinShare, tolerance)

		// Transactions of both kinds were charged 21000 gas, and their means
		// differ. Over all transactions, the mean is 36750ns; at 21000 gas it
		// is 31500ns and at 42000 gas 42000ns.
		require.Equal("all", all.name)
		require.Equal(uint64(8), all.count)
		require.InDelta(36_750, all.meanNanos, tolerance)
		require.InDelta(txGas/8.0, all.meanGas, tolerance)
		require.InDelta(float64(txNanos)/txGas, all.perGas, tolerance)
		const (
			within  = 2100*2100 + 4200*4200 + 2*10_500*10_500 + 2*10_500*10_500
			between = 4*5250*5250 + 4*5250*5250
		)
		require.InDelta(float64(within)/(within+between), all.withinShare, tolerance)
		require.InDelta(math.Sqrt((within+between)/7.0)/36_750, all.cv, tolerance)
		require.InDelta(txNanos/(instructionNanos+txNanos), all.timeShare, tolerance)
		require.InDelta(txGas/(instructionGas+txGas), all.gasShare, tolerance)
	})

	t.Run("only instructions", func(t *testing.T) {
		require := require.New(t)
		report := analyzeOpLatency(opLatencyStats{instructions: instructions}, testClockReadNanos)
		require.Empty(report.precompileRows)
		require.Empty(report.codeDepositRows)
		require.Empty(report.txRows)
		for _, g := range append(report.txGroups, report.precompiles, report.codeDeposits) {
			require.Zero(g.count)
			for _, metric := range []float64{g.meanNanos, g.meanGas, g.perGas, g.log2Deviation, g.cv, g.withinShare} {
				require.True(math.IsNaN(metric))
			}
		}
	})

	t.Run("no baseline", func(t *testing.T) {
		require := require.New(t)
		report := analyzeOpLatency(opLatencyStats{
			txs: []vm.OpLatencyTxStat{
				{IntrinsicGas: 21_000, Count: 1, Mean: 21_000 + testClockReadNanos, Reads: 1},
			},
		}, testClockReadNanos)
		require.Nil(report.baseline)
		all := report.txGroups[0]
		require.InDelta(1, all.perGas, tolerance)
		require.True(math.IsNaN(all.log2Deviation))
		_, ok := report.log2Deviation(&report.txRows[0])
		require.False(ok)
	})
}

func TestAnalyzeOpLatencyPrecompilesAndCodeDeposits(t *testing.T) {
	require := require.New(t)
	const tolerance = 1e-9
	var (
		ecrecover = common.BytesToAddress([]byte{1})
		sha256    = common.BytesToAddress([]byte{2})
	)
	report := analyzeOpLatency(opLatencyStats{
		// The baseline is 1ns per gas.
		instructions: []vm.OpLatencyStat{{Op: vm.ADD, Gas: 2, Count: 1, Mean: 2 + testClockReadNanos, Reads: 1}},
		callsOutOfGas: []vm.OpLatencyStat{
			{Op: vm.CALL, Gas: 700, Count: 3, Mean: 20 + testClockReadNanos, Reads: 1},
			{Op: vm.STATICCALL, Gas: 900, Count: 1, Mean: 60 + testClockReadNanos, Reads: 1},
		},
		createCollisions: []vm.OpLatencyStat{
			{Op: vm.CREATE2, Gas: 100_000, Count: 2, Mean: 500 + testClockReadNanos, Reads: 1},
		},
		precompiles: []vm.OpLatencyPrecompileStat{
			{Address: ecrecover, Gas: 3000, Count: 2, Mean: 30_000 + testClockReadNanos, StdDev: 1000, Reads: 1},
			{Address: sha256, Gas: 3000, Count: 2, Mean: 3000 + testClockReadNanos, StdDev: 1000, Reads: 1},
			{Address: sha256, Gas: 500, OutOfGas: true, Count: 2, Mean: 50 + testClockReadNanos, Reads: 1},
		},
		codeDeposits: []vm.OpLatencyCodeDepositStat{
			{Gas: 2000, Count: 1, Mean: 2000 + testClockReadNanos, Reads: 1},
			{Gas: 4000, Count: 1, Mean: 6000 + testClockReadNanos, Reads: 1},
		},
	}, testClockReadNanos)
	require.Len(report.precompileRows, 2)
	require.Equal("PRECOMPILE_"+ecrecover.Hex(), report.precompileRows[0].name())
	require.InDelta(30_000, report.precompileRows[0].netMean, tolerance)
	require.Len(report.precompileOutOfGasRows, 1)
	require.Equal("PRECOMPILE_OOG_"+sha256.Hex(), report.precompileOutOfGasRows[0].name())
	require.InDelta(50, report.precompileOutOfGasRows[0].netMean, tolerance)
	require.Len(report.callOutOfGasRows, 2)
	require.Equal("CALL_OOG", report.callOutOfGasRows[0].name())
	require.Equal("STATICCALL_OOG", report.callOutOfGasRows[1].name())
	require.InDelta(20, report.callOutOfGasRows[0].netMean, tolerance)
	require.Len(report.collisionRows, 1)
	require.Equal("CREATE2_COLLISION", report.collisionRows[0].name())
	require.InDelta(500, report.collisionRows[0].netMean, tolerance)
	require.Len(report.codeDepositRows, 2)
	require.Equal("CODE_DEPOSIT", report.codeDepositRows[0].name())
	require.InDelta(2000, report.codeDepositRows[0].netMean, tolerance)

	const (
		instructionNanos = 2
		instructionGas   = 2
		precompileNanos  = 2*30_000 + 2*3000
		precompileGas    = 4 * 3000
		outOfGasNanos    = 2 * 50
		outOfGasGas      = 2 * 500
		callNanos        = 3*20 + 60
		callGas          = 3*700 + 900
		collisionNanos   = 2 * 500
		collisionGas     = 2 * 100_000
		depositNanos     = 2000 + 6000
		depositGas       = 2000 + 4000
		allNanos         = instructionNanos + precompileNanos + outOfGasNanos + callNanos + collisionNanos + depositNanos
		allGas           = instructionGas + precompileGas + outOfGasGas + callGas + collisionGas + depositGas
	)

	p := report.precompiles
	require.Equal(uint64(4), p.count)
	require.InDelta(16_500, p.meanNanos, tolerance)
	require.InDelta(3000, p.meanGas, tolerance)
	require.InDelta(5.5, p.perGas, tolerance)
	require.InDelta(math.Log2(5.5), p.log2Deviation, tolerance)
	// The two precompiles charged the same gas, but by different rules, so
	// the difference between them is not variance within a price.
	const (
		within  = 1000*1000 + 1000*1000
		between = 4 * 13_500 * 13_500
	)
	require.InDelta(float64(within)/(within+between), p.withinShare, tolerance)
	require.InDelta(math.Sqrt((within+between)/3.0)/16_500, p.cv, tolerance)
	require.InDelta(float64(precompileNanos)/allNanos, p.timeShare, tolerance)
	require.InDelta(float64(precompileGas)/allGas, p.gasShare, tolerance)

	calls := report.callsOutOfGas
	require.Equal(uint64(4), calls.count)
	require.InDelta(30, calls.meanNanos, tolerance)
	require.InDelta(750, calls.meanGas, tolerance)
	require.InDelta(float64(callNanos)/allNanos, calls.timeShare, tolerance)
	require.InDelta(float64(callGas)/allGas, calls.gasShare, tolerance)

	c := report.collisions
	require.Equal(uint64(2), c.count)
	require.InDelta(500, c.meanNanos, tolerance)
	require.InDelta(100_000, c.meanGas, tolerance)
	require.InDelta(0.005, c.perGas, tolerance)
	require.InDelta(float64(collisionNanos)/allNanos, c.timeShare, tolerance)
	require.InDelta(float64(collisionGas)/allGas, c.gasShare, tolerance)

	oog := report.precompilesOutOfGas
	require.Equal(uint64(2), oog.count)
	require.InDelta(50, oog.meanNanos, tolerance)
	require.InDelta(500, oog.meanGas, tolerance)
	require.InDelta(0.1, oog.perGas, tolerance)
	require.InDelta(float64(outOfGasNanos)/allNanos, oog.timeShare, tolerance)
	require.InDelta(float64(outOfGasGas)/allGas, oog.gasShare, tolerance)

	d := report.codeDeposits
	require.Equal(uint64(2), d.count)
	require.InDelta(4000, d.meanNanos, tolerance)
	require.InDelta(3000, d.meanGas, tolerance)
	require.InDelta(4.0/3, d.perGas, tolerance)
	require.InDelta(math.Log2(4.0/3), d.log2Deviation, tolerance)
	// Both deposits differ from their mean by 2000ns, at different gas.
	require.InDelta(0, d.withinShare, tolerance)
	require.InDelta(1/math.Sqrt2, d.cv, tolerance)
	require.InDelta(float64(depositNanos)/allNanos, d.timeShare, tolerance)
	require.InDelta(float64(depositGas)/allGas, d.gasShare, tolerance)

	// Neither is part of the instruction metrics.
	require.InDelta(0, report.shareDistance, tolerance)
}

func TestAnalyzeOpLatencyReads(t *testing.T) {
	require := require.New(t)
	const tolerance = 1e-9
	// Every row's latency, net of the clock reads it includes, is 100ns.
	report := analyzeOpLatency(opLatencyStats{
		instructions: []vm.OpLatencyStat{
			{Op: vm.ADD, Gas: 3, Count: 1, Mean: 100 + testClockReadNanos, Reads: 1},
			// A CALL that ran a nested frame reads the clock again.
			{Op: vm.CALL, Gas: 100, Count: 4, Mean: 100 + 2*testClockReadNanos, Reads: 2},
			// Free instructions are no different.
			{Op: vm.STOP, Gas: 0, Count: 1, Mean: 100 + testClockReadNanos, Reads: 1},
		},
		precompiles: []vm.OpLatencyPrecompileStat{
			// A stateful precompile that called back into the EVM twice.
			{Address: common.BytesToAddress([]byte{1}), Gas: 3000, Count: 1, Mean: 100 + 3*testClockReadNanos, Reads: 3},
		},
		codeDeposits: []vm.OpLatencyCodeDepositStat{
			{Gas: 2000, Count: 1, Mean: 100 + testClockReadNanos, Reads: 1},
		},
		txs: []vm.OpLatencyTxStat{
			// Half of the transactions called a precompile directly.
			{IntrinsicGas: 21_000, Count: 2, Mean: 100 + 1.5*testClockReadNanos, Reads: 1.5},
			// A contract creation: the init code and the code deposit.
			{IntrinsicGas: 53_000, RanCode: true, Count: 1, Mean: 100 + 3*testClockReadNanos, Reads: 3},
		},
		tasks: []vm.OpLatencyTaskStat{
			// A validate task that executed the transaction again: four pauses
			// and the transaction.
			{Kind: vm.OpLatencyValidateTask, Gas: 1, Count: 1, Mean: 100 + 6*testClockReadNanos, Reads: 6},
		},
	}, testClockReadNanos)

	var rows []opLatencyRow
	for _, group := range [][]opLatencyRow{report.rows, report.precompileRows, report.codeDepositRows, report.txRows, report.taskRows} {
		rows = append(rows, group...)
	}
	require.Len(rows, 8)
	for _, row := range rows {
		require.InDeltaf(100, row.netMean, tolerance, "%s at gas %d", row.name(), row.Gas)
	}
	// The CALLs are most of the instructions, and their two clock reads are
	// left out of the baseline.
	require.Equal(vm.CALL, report.baseline.Op)
	require.InDelta(1, report.baseline.perGas, tolerance)
}

func TestAnalyzeOpLatencyTasks(t *testing.T) {
	require := require.New(t)
	const tolerance = 1e-9
	report := analyzeOpLatency(opLatencyStats{
		instructions: []vm.OpLatencyStat{{Op: vm.ADD, Gas: 3, Count: 1, Mean: 30 + testClockReadNanos, Reads: 1}},
		tasks: []vm.OpLatencyTaskStat{
			{Kind: vm.OpLatencyExecuteTask, Gas: 1, Count: 2, Mean: 100 + testClockReadNanos, Reads: 1},
			{Kind: vm.OpLatencyValidateTask, Gas: 1, Count: 2, Mean: 300 + 3*testClockReadNanos, Reads: 3},
		},
	}, testClockReadNanos)
	s := report.tasks
	require.Equal(uint64(4), s.count)
	require.InDelta(200, s.meanNanos, tolerance)
	require.InDelta(1, s.meanGas, tolerance)
	require.InDelta(200, s.perGas, tolerance)
	// Execute and validate tasks are priced apart although both at 1 gas, so
	// all of the variance lies between prices.
	require.InDelta(0, s.withinShare, tolerance)
	// The tasks count towards all the time and gas recorded.
	require.InDelta(800.0/(30+800), s.timeShare, tolerance)
	require.InDelta(4.0/(3+4), s.gasShare, tolerance)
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
	stop, err := startOpLatencyProfiling(logging.NoLog{}, path)
	require.NoError(err)
	t.Cleanup(func() {
		vm.SetOpLatencyProfiling(false)
		vm.ResetOpLatencyStats()
	})
	require.True(vm.OpLatencyProfilingEnabled())

	const runs = 5
	for i := 0; i < runs; i++ {
		// As a parallel executor's task would apply it.
		task := evm.BeginOpLatencyTask()
		applyTx(common.BytesToAddress([]byte("contract")), nil)
		task.End(vm.OpLatencyValidateTask, 1)
		// A call to a precompile runs no code, and the precompile's run is
		// reported on its own.
		applyTx(identity, identityInput)
		// So is storing the code of a created contract.
		applyCreate()
	}
	// Like a plain transfer, a call to an account without code runs none.
	applyTx(common.Address{'e', 'o', 'a'}, nil)
	// A precompile that is supplied with too little gas does not run.
	applyOutOfGas(identity, identityInput, identityGas-1)
	// Nor does a CALL that cannot pay for itself: six PUSH1 and a GAS leave
	// 50 gas for it.
	starved := common.BytesToAddress([]byte("starved"))
	cfg.State.SetCode(starved, []byte{
		byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.PUSH1), 0,
		byte(vm.GAS), byte(vm.CALL),
	})
	applyOutOfGas(starved, nil, 6*3+2+50)

	require.NoError(stop())
	require.False(vm.OpLatencyProfilingEnabled())

	file, err := os.Open(path)
	require.NoError(err)
	defer file.Close()
	rows, err := csv.NewReader(file).ReadAll()
	require.NoError(err)

	require.Equal(opLatencyCSVHeader, rows[0])
	type key struct{ op, gas string }
	var (
		counts    = make(map[key]string)
		baselines int
	)
	for _, row := range rows[1:] {
		counts[key{row[0], row[1]}] = row[2]
		if strings.Contains(row[0], "OOG") {
			// Finding out that a call cannot pay for itself can take no
			// longer than the clock reads subtracted.
			continue
		}

		mean, err := strconv.ParseFloat(row[3], 64)
		require.NoError(err)
		// Still positive once the clock read has been subtracted.
		require.Positive(mean)
		stdDev, err := strconv.ParseFloat(row[4], 64)
		require.NoError(err)
		require.GreaterOrEqual(stdDev, 0.0)

		cv, err := strconv.ParseFloat(row[5], 64)
		require.NoError(err)
		// A row of a single transaction has a standard deviation of zero.
		require.InDelta(stdDev/mean, cv, 1e-12*cv)

		gas, err := strconv.ParseUint(row[1], 10, 64)
		require.NoError(err)
		if gas == 0 {
			require.Empty(row[6], "latency per gas is undefined for free instructions")
			require.Empty(row[7], "deviation is undefined for free instructions")
			continue
		}
		meanPerGas, err := strconv.ParseFloat(row[6], 64)
		require.NoError(err)
		require.InEpsilon(mean/float64(gas), meanPerGas, 1e-12)

		deviation, err := strconv.ParseFloat(row[7], 64)
		require.NoError(err)
		if deviation == 0 {
			baselines++
		}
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
	require.Equal(1, baselines, "exactly one row should be the baseline")
}
