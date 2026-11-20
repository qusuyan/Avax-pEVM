// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package main

import (
	"encoding/csv"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"

	"github.com/ava-labs/libevm/core/vm"
	"go.uber.org/zap"

	"github.com/ava-labs/avalanchego/utils/logging"
	"github.com/ava-labs/avalanchego/utils/perms"
)

// startOpLatencyProfiling turns on the EVM interpreter's per-instruction
// latency profiling. The returned function stops profiling and writes the
// recorded statistics to path as CSV, with one row per (opcode, gas) pair. It
// also measures the cost of the clock read that is included in every recorded
// latency and subtracts it from the reported means, and logs how well gas
// tracks latency overall.
//
// The output file is created up front so that an unwritable path fails before
// the benchmark runs rather than after it.
func startOpLatencyProfiling(log logging.Logger, path string) (func() error, error) {
	if err := os.MkdirAll(filepath.Dir(path), perms.ReadWriteExecute); err != nil {
		return nil, fmt.Errorf("create op latency output directory: %w", err)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perms.ReadWrite)
	if err != nil {
		return nil, fmt.Errorf("open op latency output file: %w", err)
	}

	vm.ResetOpLatencyStats()
	vm.SetOpLatencyProfiling(true)
	log.Info("per-instruction latency profiling enabled", zap.String("output-file", path))

	return func() error {
		vm.SetOpLatencyProfiling(false)
		stats := vm.OpLatencyStats()
		clockReadNanos := measureClockReadNanos()
		report := analyzeOpLatency(stats, clockReadNanos)

		if err := writeOpLatencyCSV(file, report); err != nil {
			_ = file.Close()
			return fmt.Errorf("write op latency output file: %w", err)
		}
		if err := file.Close(); err != nil {
			return fmt.Errorf("close op latency output file: %w", err)
		}

		var instructions uint64
		for _, s := range stats {
			instructions += s.Count
		}
		log.Info("per-instruction latency report written",
			zap.String("output-file", path),
			zap.Int("op-gas-pairs", len(stats)),
			zap.Uint64("instructions", instructions),
			// Already subtracted from the means in the file.
			zap.Float64("clock-read-ns", clockReadNanos),
		)

		if report.baseline == nil {
			log.Warn("no executed instruction charged gas: gas cannot be compared with latency")
			return nil
		}
		log.Info("gas versus latency",
			// The (opcode, gas) pair that log2_deviation is measured against.
			zap.Stringer("baseline-op", report.baseline.Op),
			zap.Uint64("baseline-gas", report.baseline.Gas),
			zap.Float64("baseline-ns-per-gas", report.baseline.perGas),
			zap.Float64("time-gas-share-distance", report.shareDistance),
			zap.Float64("log-log-slope", report.logLogSlope),
			zap.Float64("log-log-r2", report.logLogR2),
			zap.Float64("spearman", report.spearman),
			zap.Float64("per-instruction-pearson", report.pearson),
			zap.Float64("within-row-variance-share", report.withinShare),
		)
		return nil
	}, nil
}

// measureClockReadNanos returns the cost of one read of the profiling clock,
// averaged over a few measurements. It is measured on the machine and in the
// process that produced the statistics rather than assumed.
func measureClockReadNanos() float64 {
	const measurements = 5
	var total float64
	for i := 0; i < measurements; i++ {
		total += vm.OpLatencyClockOverhead()
	}
	return total / measurements
}

// opLatencyRow is the report's view of one (opcode, gas) pair.
type opLatencyRow struct {
	vm.OpLatencyStat
	// netMean is the mean latency in nanoseconds with the clock read removed.
	netMean float64
	// perGas is netMean divided by Gas. It is meaningful only when Gas is
	// non-zero.
	perGas float64
}

// opLatencyReport describes how the gas charged for instructions relates to
// the time they took. A summary metric is NaN when the data cannot define it.
type opLatencyReport struct {
	rows []opLatencyRow

	// baseline is the typical instruction that the others are compared with:
	// ordering every executed instruction that charged gas by its latency per
	// gas, it is the (opcode, gas) pair of the one in the middle. It is nil if
	// no executed instruction charged gas.
	baseline *opLatencyRow

	// shareDistance is the total variation distance between how time and how
	// gas are distributed over the rows: the fraction of all gas that would
	// have to be moved between instructions for gas to be proportional to time.
	// 0 means gas tracks time exactly and 1 means they are unrelated.
	shareDistance float64

	// logLogSlope and logLogR2 are the slope and the coefficient of
	// determination of a least-squares fit of log(latency) against log(gas),
	// weighted by execution count. A slope of 1 means latency is proportional
	// to gas; below 1 means expensive instructions are charged more per unit of
	// time than cheap ones.
	logLogSlope, logLogR2 float64

	// spearman is the rank correlation between gas and mean latency across the
	// rows. It is 1 whenever charging more gas always means taking longer,
	// regardless of by how much.
	spearman float64

	// pearson is the correlation between the gas charged for an instruction
	// and the time it took, over every executed instruction rather than over
	// the rows. Unlike the metrics above it is lowered by instructions that
	// charge the same gas taking different amounts of time.
	pearson float64

	// withinShare is the fraction of the variance of instruction latency that
	// is found among executions of the same opcode at the same gas. It is the
	// part of the variation in time that gas cannot account for however it is
	// priced, because the gas charged was identical.
	withinShare float64
}

// analyzeOpLatency removes clockReadNanos, the measurement overhead included
// in every recorded latency, from the mean of each entry of stats and compares
// the result with the gas charged.
func analyzeOpLatency(stats []vm.OpLatencyStat, clockReadNanos float64) opLatencyReport {
	r := opLatencyReport{rows: make([]opLatencyRow, len(stats))}

	var (
		charged                            []*opLatencyRow // rows that charged gas
		chargedCount, totalNanos, totalGas float64
	)
	for i, s := range stats {
		row := &r.rows[i]
		row.OpLatencyStat = s
		// Noise in either measurement must not produce a negative latency.
		row.netMean = max(s.Mean-clockReadNanos, 0)
		totalNanos += float64(s.Count) * row.netMean
		totalGas += float64(s.Count) * float64(s.Gas)
		if s.Gas != 0 {
			row.perGas = row.netMean / float64(s.Gas)
			charged = append(charged, row)
			chargedCount += float64(s.Count)
		}
	}

	// The baseline is the median latency per gas, weighting each row by the
	// number of instructions it summarises.
	byPerGas := append([]*opLatencyRow(nil), charged...)
	sort.SliceStable(byPerGas, func(i, j int) bool { return byPerGas[i].perGas < byPerGas[j].perGas })
	var seen float64
	for _, row := range byPerGas {
		if seen += float64(row.Count); 2*seen >= chargedCount {
			r.baseline = row
			break
		}
	}

	r.shareDistance = math.NaN()
	if totalNanos > 0 && totalGas > 0 {
		r.shareDistance = 0
		for i := range r.rows {
			row := &r.rows[i]
			weight := float64(row.Count)
			r.shareDistance += math.Abs(weight*row.netMean/totalNanos-weight*float64(row.Gas)/totalGas) / 2
		}
	}

	r.pearson, r.withinShare = perInstructionCorrelation(r.rows)

	// Rows whose latency was not distinguishable from the clock read have no
	// logarithm and are left out of the fit.
	var logGas, logNanos, weights []float64
	for _, row := range charged {
		if row.netMean > 0 {
			logGas = append(logGas, math.Log(float64(row.Gas)))
			logNanos = append(logNanos, math.Log(row.netMean))
			weights = append(weights, float64(row.Count))
		}
	}
	r.logLogSlope, r.logLogR2 = weightedLinearFit(logGas, logNanos, weights)

	gas := make([]float64, len(charged))
	nanos := make([]float64, len(charged))
	ones := make([]float64, len(charged))
	for i, row := range charged {
		gas[i], nanos[i], ones[i] = float64(row.Gas), row.netMean, 1
	}
	// Spearman's coefficient is the Pearson correlation of the ranks, which is
	// the square root of the fit's r2 with the sign of its slope.
	slope, r2 := weightedLinearFit(ranks(gas), ranks(nanos), ones)
	r.spearman = math.Copysign(math.Sqrt(r2), slope)

	return r
}

// perInstructionCorrelation treats every executed instruction as one
// observation of (gas, latency) and returns the Pearson correlation between
// the two, along with the fraction of the latency variance that lies within
// rows rather than between them. The individual latencies are not kept, but
// the count, mean and standard deviation of each row determine both exactly.
// Either result is NaN if the data cannot define it.
func perInstructionCorrelation(rows []opLatencyRow) (pearson, withinShare float64) {
	var count, meanGas, meanNanos float64
	for i := range rows {
		n := float64(rows[i].Count)
		count += n
		meanGas += n * float64(rows[i].Gas)
		meanNanos += n * rows[i].netMean
	}
	meanGas /= count
	meanNanos /= count

	var covariance, gasVariance, between, within float64
	for i := range rows {
		row := &rows[i]
		n := float64(row.Count)
		dGas, dNanos := float64(row.Gas)-meanGas, row.netMean-meanNanos
		covariance += n * dGas * dNanos
		gasVariance += n * dGas * dGas
		between += n * dNanos * dNanos
		// StdDev is the sample standard deviation, so this is the row's sum of
		// squared deviations from its own mean.
		within += (n - 1) * row.StdDev * row.StdDev
	}
	total := between + within
	return covariance / math.Sqrt(gasVariance*total), within / total
}

// coefficientOfVariation returns the row's standard deviation relative to its
// mean, and whether it is defined. At 1, an execution one standard deviation
// slower than the mean takes twice as long as the mean.
func (row *opLatencyRow) coefficientOfVariation() (float64, bool) {
	if row.netMean <= 0 {
		return 0, false
	}
	return row.StdDev / row.netMean, true
}

// log2Deviation returns how far row's latency per gas is from the baseline's,
// as a base-2 logarithm, and whether it is defined. 0 means the same latency
// per gas as the baseline, +1 means taking twice as long per unit of gas, and
// -1 means being charged twice as much per unit of time.
func (r *opLatencyReport) log2Deviation(row *opLatencyRow) (float64, bool) {
	if r.baseline == nil || r.baseline.perGas <= 0 || row.Gas == 0 || row.perGas <= 0 {
		return 0, false
	}
	return math.Log2(row.perGas / r.baseline.perGas), true
}

// weightedLinearFit returns the slope and coefficient of determination of the
// weighted least-squares line through the points (xs[i], ys[i]). Both are NaN
// if the points do not determine a line.
func weightedLinearFit(xs, ys, weights []float64) (slope, r2 float64) {
	var total, meanX, meanY float64
	for i, w := range weights {
		total += w
		meanX += w * xs[i]
		meanY += w * ys[i]
	}
	meanX /= total
	meanY /= total

	var sxx, sxy, syy float64
	for i, w := range weights {
		dx, dy := xs[i]-meanX, ys[i]-meanY
		sxx += w * dx * dx
		sxy += w * dx * dy
		syy += w * dy * dy
	}
	return sxy / sxx, sxy * sxy / (sxx * syy)
}

// ranks returns the 1-based rank of every value, giving equal values the
// average of the ranks they span.
func ranks(values []float64) []float64 {
	order := make([]int, len(values))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool { return values[order[i]] < values[order[j]] })

	out := make([]float64, len(values))
	for start := 0; start < len(order); {
		end := start
		for end+1 < len(order) && values[order[end+1]] == values[order[start]] {
			end++
		}
		for i := start; i <= end; i++ {
			out[order[i]] = float64(start+end)/2 + 1
		}
		start = end + 1
	}
	return out
}

// writeOpLatencyCSV writes one row per (opcode, gas) pair of report. The mean
// is net of the clock read. The standard deviation is unaffected by a constant
// offset and is written as recorded.
func writeOpLatencyCSV(out io.Writer, report opLatencyReport) error {
	w := csv.NewWriter(out)
	if err := w.Write([]string{"op", "gas", "count", "mean_ns", "stddev_ns", "cv", "mean_ns_per_gas", "log2_deviation"}); err != nil {
		return err
	}
	for i := range report.rows {
		row := &report.rows[i]
		// Latency per gas is undefined for instructions that are free, such as
		// STOP and RETURN, so the fields derived from it are left empty.
		var cv, perGas, deviation string
		if v, ok := row.coefficientOfVariation(); ok {
			cv = formatFloat(v)
		}
		if row.Gas != 0 {
			perGas = formatFloat(row.perGas)
		}
		if d, ok := report.log2Deviation(row); ok {
			deviation = formatFloat(d)
		}
		if err := w.Write([]string{
			row.Op.String(),
			strconv.FormatUint(row.Gas, 10),
			strconv.FormatUint(row.Count, 10),
			formatFloat(row.netMean),
			formatFloat(row.StdDev),
			cv,
			perGas,
			deviation,
		}); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}

func formatFloat(v float64) string {
	return strconv.FormatFloat(v, 'g', -1, 64)
}
