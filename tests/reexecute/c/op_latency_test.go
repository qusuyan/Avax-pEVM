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
	"testing"

	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/core/vm/runtime"
	"github.com/stretchr/testify/require"

	"github.com/ava-labs/avalanchego/utils/logging"
)

var opLatencyCSVHeader = []string{"op", "gas", "count", "mean_ns", "stddev_ns", "cv", "mean_ns_per_gas", "log2_deviation"}

// In these tests every recorded mean is the intended latency plus a clock read
// of testClockReadNanos.
const testClockReadNanos = 10

func TestWriteOpLatencyCSV(t *testing.T) {
	require := require.New(t)

	report := analyzeOpLatency([]vm.OpLatencyStat{
		{Op: vm.STOP, Gas: 0, Count: 2, Mean: 110, StdDev: 0.25},
		{Op: vm.ADD, Gas: 2, Count: 10, Mean: 90, StdDev: 7},
		{Op: vm.MUL, Gas: 5, Count: 4, Mean: 410, StdDev: 30},
		{Op: vm.SLOAD, Gas: 100, Count: 4, Mean: 1010, StdDev: 8000},
		{Op: vm.JUMPDEST, Gas: 1, Count: 3, Mean: 5, StdDev: 1.5},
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
		// The clock read is subtracted from the mean but not from the standard
		// deviation, and cv is the ratio of the two. An instruction that charges
		// no gas has no latency per gas.
		{"STOP", "0", "2", "100", "0.25", "0.0025", "", ""},
		// The baseline does not deviate from itself.
		{"ADD", "2", "10", "80", "7", "0.0875", "40", "0"},
		// Twice the baseline's latency per gas.
		{"MUL", "5", "4", "400", "30", "0.075", "80", "1"},
		// A quarter of the baseline's latency per gas.
		{"SLOAD", "100", "4", "1000", "8000", "8", "10", "-2"},
		// A mean below the clock read is reported as zero, not as negative, and
		// has neither a logarithm nor a spread relative to it.
		{"JUMPDEST", "1", "3", "0", "1.5", "", "0", ""},
	}, rows)

	// Time is split 200:800:1600:4000:0 and gas 0:20:20:400:3 over the rows.
	// The rows with a larger share of time than of gas exceed it by
	// 200/6600 + (800/6600 - 20/443) + (1600/6600 - 20/443).
	require.InDelta(0.303646, report.shareDistance, 1e-6)
}

func TestAnalyzeOpLatencySummary(t *testing.T) {
	// stat returns an entry whose latency net of the clock read is nanos.
	stat := func(op vm.OpCode, gas uint64, nanos float64) vm.OpLatencyStat {
		return vm.OpLatencyStat{Op: op, Gas: gas, Count: 1, Mean: nanos + testClockReadNanos}
	}
	const tolerance = 1e-9

	t.Run("latency proportional to gas", func(t *testing.T) {
		require := require.New(t)
		report := analyzeOpLatency([]vm.OpLatencyStat{
			stat(vm.ADD, 1, 30),
			stat(vm.MUL, 2, 60),
			stat(vm.SLOAD, 4, 120),
		}, testClockReadNanos)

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
		report := analyzeOpLatency([]vm.OpLatencyStat{
			stat(vm.ADD, 1, 10),
			stat(vm.MUL, 4, 20),
			stat(vm.SLOAD, 16, 40),
		}, testClockReadNanos)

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
		report := analyzeOpLatency([]vm.OpLatencyStat{
			stat(vm.ADD, 1, 500),
			stat(vm.MUL, 2, 70),
			stat(vm.SLOAD, 4, 30),
		}, testClockReadNanos)

		require.InDelta(-1, report.spearman, tolerance)
		require.Negative(report.logLogSlope)
	})

	t.Run("same gas takes different amounts of time", func(t *testing.T) {
		require := require.New(t)
		// Four instructions: two charged 1 gas that took 0ns and 20ns, and two
		// charged 3 gas that took 20ns and 40ns. Two values d either side of
		// their mean have a sample standard deviation of d*sqrt(2).
		spread := 10 * math.Sqrt2
		report := analyzeOpLatency([]vm.OpLatencyStat{
			{Op: vm.ADD, Gas: 1, Count: 2, Mean: 10 + testClockReadNanos, StdDev: spread},
			{Op: vm.MUL, Gas: 3, Count: 2, Mean: 30 + testClockReadNanos, StdDev: spread},
		}, testClockReadNanos)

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
			report := analyzeOpLatency(stats, testClockReadNanos)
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

func TestOpLatencyReport(t *testing.T) {
	require := require.New(t)

	// The directory does not exist yet and must be created.
	path := filepath.Join(t.TempDir(), "nested", "op_latency.csv")
	stop, err := startOpLatencyProfiling(logging.NoLog{}, path)
	require.NoError(err)
	t.Cleanup(func() {
		vm.SetOpLatencyProfiling(false)
		vm.ResetOpLatencyStats()
	})
	require.True(vm.OpLatencyProfilingEnabled())

	// PUSH1 1; PUSH1 2; ADD; POP; STOP
	code := []byte{
		byte(vm.PUSH1), 1,
		byte(vm.PUSH1), 2,
		byte(vm.ADD),
		byte(vm.POP),
		byte(vm.STOP),
	}
	const runs = 5
	for i := 0; i < runs; i++ {
		_, _, err := runtime.Execute(code, nil, nil)
		require.NoError(err)
	}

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

		mean, err := strconv.ParseFloat(row[3], 64)
		require.NoError(err)
		// Still positive once the clock read has been subtracted.
		require.Positive(mean)
		stdDev, err := strconv.ParseFloat(row[4], 64)
		require.NoError(err)
		require.GreaterOrEqual(stdDev, 0.0)

		cv, err := strconv.ParseFloat(row[5], 64)
		require.NoError(err)
		require.InEpsilon(stdDev/mean, cv, 1e-12)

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
		{"PUSH1", "3"}: strconv.Itoa(2 * runs),
		{"ADD", "3"}:   strconv.Itoa(runs),
		{"POP", "2"}:   strconv.Itoa(runs),
		{"STOP", "0"}:  strconv.Itoa(runs),
	}, counts)
	require.Equal(1, baselines, "exactly one row should be the baseline")
}
