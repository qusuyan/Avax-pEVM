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

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/vm"
	"go.uber.org/zap"

	"github.com/ava-labs/avalanchego/utils/logging"
	"github.com/ava-labs/avalanchego/utils/perms"
)

// startOpLatencyProfiling turns on the EVM interpreter's per-instruction
// latency profiling. The returned function stops profiling and writes the
// recorded statistics to path as CSV, with one row per (opcode, gas) pair,
// followed by rows for calls and creations that could not pay for themselves,
// creations that found their address taken, precompile runs, calls to
// precompiles that ran out of gas, code deposits and the time transactions
// spent outside the interpreter loop. It also measures the cost of the clock
// read that is included in every recorded latency and subtracts it from the
// reported means, and logs how well gas tracks latency overall.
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
		stats := opLatencyStats{
			instructions:     vm.OpLatencyStats(),
			callsOutOfGas:    vm.OpLatencyCallOutOfGasStats(),
			createCollisions: vm.OpLatencyCreateCollisionStats(),
			precompiles:      vm.OpLatencyPrecompileStats(),
			codeDeposits:     vm.OpLatencyCodeDepositStats(),
			txs:              vm.OpLatencyTxStats(),
			tasks:            vm.OpLatencyTaskStats(),
		}
		untimedTxs, untimedGas := vm.OpLatencyUntimedTxGas()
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
		for _, s := range stats.instructions {
			instructions += s.Count
		}
		log.Info("per-instruction latency report written",
			zap.String("output-file", path),
			zap.Int("op-gas-pairs", len(stats.instructions)),
			zap.Uint64("instructions", instructions),
			zap.Int("call-out-of-gas-rows", len(report.callOutOfGasRows)),
			zap.Int("create-collision-rows", len(report.collisionRows)),
			zap.Int("precompile-rows", len(report.precompileRows)),
			zap.Int("precompile-out-of-gas-rows", len(report.precompileOutOfGasRows)),
			zap.Int("code-deposit-rows", len(stats.codeDeposits)),
			zap.Int("tx-rows", len(stats.txs)),
			zap.Int("task-rows", len(stats.tasks)),
			// Already subtracted from the means in the file.
			zap.Float64("clock-read-ns", clockReadNanos),
		)

		if report.baseline == nil {
			log.Warn("no executed instruction charged gas: gas cannot be compared with latency")
		} else {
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
		}

		if len(report.callOutOfGasRows) > 0 {
			logOpLatencySummary(log, "calls out of gas versus the gas they burned", report.callsOutOfGas, "mean-gas")
		}
		if len(report.collisionRows) > 0 {
			logOpLatencySummary(log, "creations finding their address taken versus the gas they cost", report.collisions, "mean-gas")
		}
		if len(report.precompileRows) > 0 {
			logOpLatencySummary(log, "precompile runs versus their gas", report.precompiles, "mean-gas")
		}
		if len(report.precompileOutOfGasRows) > 0 {
			logOpLatencySummary(log, "precompile calls out of gas versus the gas they burned", report.precompilesOutOfGas, "mean-gas")
		}
		if len(stats.codeDeposits) > 0 {
			logOpLatencySummary(log, "code deposits versus their gas", report.codeDeposits, "mean-gas")
		}
		// Only the prebuilt-schedule executor times its tasks.
		if len(stats.tasks) > 0 {
			logOpLatencySummary(log, "parallel executor tasks outside the transactions they apply versus their gas", report.tasks, "mean-gas")
		}
		if len(stats.txs) == 0 {
			log.Warn("no transaction was recorded: time outside the interpreter loop is not reported")
			return nil
		}
		for _, g := range report.txGroups {
			logOpLatencySummary(log, "time outside the interpreter loop versus intrinsic gas", g, "mean-intrinsic-gas",
				zap.String("txs", g.name),
			)
		}
		// Such as the gas for verifying predicates, which happens with the
		// block.
		log.Info("intrinsic gas for work outside the transactions, left out of their rows",
			zap.Uint64("txs", untimedTxs),
			zap.Uint64("gas", untimedGas),
		)
		return nil
	}, nil
}

func logOpLatencySummary(log logging.Logger, msg string, s opLatencySummary, gasField string, fields ...zap.Field) {
	log.Info(msg, append(fields,
		zap.Uint64("count", s.count),
		zap.Float64("mean-ns", s.meanNanos),
		zap.Float64(gasField, s.meanGas),
		zap.Float64("ns-per-gas", s.perGas),
		zap.Float64("log2-deviation", s.log2Deviation),
		zap.Float64("cv", s.cv),
		zap.Float64("within-row-variance-share", s.withinShare),
		zap.Float64("time-share", s.timeShare),
		zap.Float64("gas-share", s.gasShare),
	)...)
}

// opLatencyStats is everything that the profiler recorded.
type opLatencyStats struct {
	instructions     []vm.OpLatencyStat
	callsOutOfGas    []vm.OpLatencyStat
	createCollisions []vm.OpLatencyStat
	precompiles      []vm.OpLatencyPrecompileStat
	codeDeposits     []vm.OpLatencyCodeDepositStat
	txs              []vm.OpLatencyTxStat
	tasks            []vm.OpLatencyTaskStat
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

// What an opLatencyRow summarises.
type opLatencyRowKind int

const (
	opLatencyInstruction opLatencyRowKind = iota
	// Call- and create-family instructions that could not pay for themselves,
	// which burn all the gas their frame had left without calling or creating
	// anything.
	opLatencyCallOutOfGas
	// CREATE and CREATE2 instructions that found their address taken, which
	// burn the gas they were to give the new contract.
	opLatencyCreateCollision
	opLatencyPrecompile
	// Calls to a precompile that ran out of gas, which burn all the gas
	// supplied to it, whether or not the precompile started.
	opLatencyPrecompileOutOfGas
	opLatencyCodeDeposit
	// The time transactions spent outside the interpreter loop: those that ran
	// no code, such as plain value transfers, and those that did.
	opLatencyTxNoCode
	opLatencyTxCode
	// The time that a parallel executor's tasks spent outside the transactions
	// they applied.
	opLatencyExecuteTask
	opLatencyValidateTask
)

// opLatencyRow is the report's view of one (opcode, gas) pair, or of the
// calls out of gas, creations finding their address taken, precompile calls,
// code deposits, transactions or parallel executor tasks that cost the same
// gas.
type opLatencyRow struct {
	// Op is meaningful only for instruction, call out-of-gas and collision
	// rows. Gas is the gas charged: by the instruction, the precompile, the
	// code deposit or, for transactions, the intrinsic gas less any for
	// verifying predicates; or the gas burned by a call that ran out of gas;
	// or the gas charged and burned by a creation that found its address
	// taken; or, for tasks, the gas that the schedule gives every task of
	// its own.
	vm.OpLatencyStat
	kind opLatencyRowKind
	// addr is the address of a precompile row's precompile.
	addr common.Address
	// netMean is the mean latency in nanoseconds with the clock reads removed.
	netMean float64
	// perGas is netMean divided by Gas. It is meaningful only when Gas is
	// non-zero.
	perGas float64
}

// name returns the row's name in the report.
func (row *opLatencyRow) name() string {
	switch row.kind {
	case opLatencyCallOutOfGas:
		return row.Op.String() + "_OOG"
	case opLatencyCreateCollision:
		return row.Op.String() + "_COLLISION"
	case opLatencyPrecompile:
		return "PRECOMPILE_" + row.addr.Hex()
	case opLatencyPrecompileOutOfGas:
		return "PRECOMPILE_OOG_" + row.addr.Hex()
	case opLatencyCodeDeposit:
		return "CODE_DEPOSIT"
	case opLatencyTxNoCode:
		return "TX_NO_CODE"
	case opLatencyTxCode:
		return "TX_CODE"
	case opLatencyExecuteTask:
		return "EXECUTE_TASK"
	case opLatencyValidateTask:
		return "VALIDATE_TASK"
	default:
		return row.Op.String()
	}
}

// priceKey identifies the rows whose work is charged by the same rule at the
// same gas. Transactions are charged intrinsic gas whether or not they run
// code, so both kinds of transaction row share a key.
func (row *opLatencyRow) priceKey() opLatencyPriceKey {
	name := "TX"
	if row.kind != opLatencyTxNoCode && row.kind != opLatencyTxCode {
		name = row.name()
	}
	return opLatencyPriceKey{name, row.Gas}
}

type opLatencyPriceKey struct {
	name string
	gas  uint64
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

	// callOutOfGasRows describe call- and create-family instructions that
	// could not pay for themselves, and precompileOutOfGasRows calls to a
	// precompile that ran out of gas, against the gas they burned.
	// collisionRows describe creations that found their address taken,
	// against the gas they were charged and burned. precompileRows and
	// codeDepositRows describe precompile runs and code deposits, which are
	// paid for by gas of their own wherever they happen. txRows describe the
	// time transactions spent outside the interpreter loop, against the
	// intrinsic gas they were charged: the base cost plus the calldata, access
	// list and contract creation costs, less any for verifying predicates.
	// taskRows describe the time that a parallel executor's execute and
	// validate tasks spent outside the transactions they applied, against the
	// gas that the schedule gives every task of its own. These rows are
	// compared with the same baseline, but are not part of the baseline or of
	// any of the metrics above, which describe instructions only.
	callOutOfGasRows, collisionRows, precompileRows, precompileOutOfGasRows, codeDepositRows, txRows, taskRows []opLatencyRow

	// callsOutOfGas, collisions, precompiles, precompilesOutOfGas,
	// codeDeposits and tasks summarise the rows of the same names. txGroups
	// summarise txRows: all of them, then those of the transactions that ran
	// no code, then those of the transactions that did.
	callsOutOfGas, collisions, precompiles, precompilesOutOfGas, codeDeposits, tasks opLatencySummary
	txGroups                                                                         []opLatencySummary
}

// opLatencySummary describes how the gas charged for a group of rows relates
// to the time their work took. A field is NaN when the data cannot define it.
type opLatencySummary struct {
	name  string
	count uint64

	// meanNanos and meanGas are the average time taken, net of clock reads,
	// and the average gas charged.
	meanNanos, meanGas float64

	// perGas is the total time divided by the total gas, and log2Deviation is
	// how far it is from the baseline's latency per gas, as a base-2
	// logarithm like the rows' log2_deviation.
	perGas, log2Deviation float64

	// cv is the standard deviation of the time over everything summarised,
	// relative to meanNanos.
	cv float64

	// withinShare is the fraction of the variance of the time that is found
	// among work charged by the same rule at the same gas (see
	// [opLatencyRow.priceKey]): the part of the variation that the gas cannot
	// account for however it is priced.
	withinShare float64

	// timeShare and gasShare are the group's shares of all the time and gas
	// recorded: that of every instruction, precompile run and code deposit,
	// of every transaction outside the interpreter loop and of every parallel
	// executor task outside the transactions it applied.
	timeShare, gasShare float64
}

// analyzeOpLatency removes the measurement overhead included in every recorded
// latency, clockReadNanos per clock read, from the mean of each entry of all,
// and compares the result with the gas charged.
func analyzeOpLatency(all opLatencyStats, clockReadNanos float64) opLatencyReport {
	stats := all.instructions
	r := opLatencyReport{rows: make([]opLatencyRow, len(stats))}

	var (
		charged                            []*opLatencyRow // rows that charged gas
		chargedCount, totalNanos, totalGas float64
	)
	for i, s := range stats {
		row := &r.rows[i]
		row.OpLatencyStat = s
		// Noise in either measurement must not produce a negative latency.
		row.netMean = max(s.Mean-s.Reads*clockReadNanos, 0)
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

	r.analyzeOthers(all, clockReadNanos, totalNanos, totalGas)
	return r
}

// newOpLatencyRow returns the row of work of the given kind that consumed gas.
// mean is the recorded mean latency, which includes reads clock reads on
// average.
func newOpLatencyRow(kind opLatencyRowKind, gas, count uint64, mean, stdDev, reads, clockReadNanos float64) opLatencyRow {
	row := opLatencyRow{
		OpLatencyStat: vm.OpLatencyStat{Gas: gas, Count: count, Mean: mean, StdDev: stdDev, Reads: reads},
		kind:          kind,
		netMean:       max(mean-reads*clockReadNanos, 0),
	}
	if gas != 0 {
		row.perGas = row.netMean / float64(gas)
	}
	return row
}

// analyzeOthers fills in the report's rows other than instruction rows, and
// their summaries. instructionNanos and instructionGas are the total time and
// gas of every instruction, net of clock reads.
func (r *opLatencyReport) analyzeOthers(all opLatencyStats, clockReadNanos, instructionNanos, instructionGas float64) {
	for _, s := range all.callsOutOfGas {
		row := newOpLatencyRow(opLatencyCallOutOfGas, s.Gas, s.Count, s.Mean, s.StdDev, s.Reads, clockReadNanos)
		row.Op = s.Op
		r.callOutOfGasRows = append(r.callOutOfGasRows, row)
	}
	for _, s := range all.createCollisions {
		row := newOpLatencyRow(opLatencyCreateCollision, s.Gas, s.Count, s.Mean, s.StdDev, s.Reads, clockReadNanos)
		row.Op = s.Op
		r.collisionRows = append(r.collisionRows, row)
	}
	for _, s := range all.precompiles {
		kind, rows := opLatencyPrecompile, &r.precompileRows
		if s.OutOfGas {
			kind, rows = opLatencyPrecompileOutOfGas, &r.precompileOutOfGasRows
		}
		row := newOpLatencyRow(kind, s.Gas, s.Count, s.Mean, s.StdDev, s.Reads, clockReadNanos)
		row.addr = s.Address
		*rows = append(*rows, row)
	}
	for _, s := range all.codeDeposits {
		r.codeDepositRows = append(r.codeDepositRows, newOpLatencyRow(opLatencyCodeDeposit, s.Gas, s.Count, s.Mean, s.StdDev, s.Reads, clockReadNanos))
	}
	var noCode, code []opLatencyRow
	for _, s := range all.txs {
		kind := opLatencyTxNoCode
		if s.RanCode {
			kind = opLatencyTxCode
		}
		row := newOpLatencyRow(kind, s.IntrinsicGas, s.Count, s.Mean, s.StdDev, s.Reads, clockReadNanos)
		r.txRows = append(r.txRows, row)
		if s.RanCode {
			code = append(code, row)
		} else {
			noCode = append(noCode, row)
		}
	}

	for _, s := range all.tasks {
		kind := opLatencyExecuteTask
		if s.Kind == vm.OpLatencyValidateTask {
			kind = opLatencyValidateTask
		}
		r.taskRows = append(r.taskRows, newOpLatencyRow(kind, s.Gas, s.Count, s.Mean, s.StdDev, s.Reads, clockReadNanos))
	}

	allNanos, allGas := instructionNanos, instructionGas
	for _, rows := range [][]opLatencyRow{r.callOutOfGasRows, r.collisionRows, r.precompileRows, r.precompileOutOfGasRows, r.codeDepositRows, r.txRows, r.taskRows} {
		for i := range rows {
			allNanos += float64(rows[i].Count) * rows[i].netMean
			allGas += float64(rows[i].Count) * float64(rows[i].Gas)
		}
	}
	r.callsOutOfGas = r.summarize("calls out of gas", r.callOutOfGasRows, allNanos, allGas)
	r.collisions = r.summarize("creations finding their address taken", r.collisionRows, allNanos, allGas)
	r.precompiles = r.summarize("precompiles", r.precompileRows, allNanos, allGas)
	r.precompilesOutOfGas = r.summarize("precompiles out of gas", r.precompileOutOfGasRows, allNanos, allGas)
	r.codeDeposits = r.summarize("code deposits", r.codeDepositRows, allNanos, allGas)
	r.tasks = r.summarize("tasks", r.taskRows, allNanos, allGas)
	r.txGroups = []opLatencySummary{
		r.summarize("all", r.txRows, allNanos, allGas),
		r.summarize("without code", noCode, allNanos, allGas),
		r.summarize("with code", code, allNanos, allGas),
	}
}

// summarize summarises rows as the group called name. allNanos and allGas are
// the total time and gas recorded.
func (r *opLatencyReport) summarize(name string, rows []opLatencyRow, allNanos, allGas float64) opLatencySummary {
	s := opLatencySummary{name: name}

	// Rows are grouped by how they are charged, to tell the variance within a
	// price from that between prices.
	type priceGroup struct{ count, nanos, mean float64 }
	var (
		count, nanos, gas float64
		byPrice           = make(map[opLatencyPriceKey]*priceGroup)
	)
	for i := range rows {
		row := &rows[i]
		n := float64(row.Count)
		s.count += row.Count
		count += n
		nanos += n * row.netMean
		gas += n * float64(row.Gas)
		k := row.priceKey()
		g := byPrice[k]
		if g == nil {
			g = new(priceGroup)
			byPrice[k] = g
		}
		g.count += n
		g.nanos += n * row.netMean
	}
	s.meanNanos = nanos / count
	s.meanGas = gas / count
	s.perGas = nanos / gas
	s.log2Deviation = math.NaN()
	if r.baseline != nil && r.baseline.perGas > 0 && s.perGas > 0 {
		s.log2Deviation = math.Log2(s.perGas / r.baseline.perGas)
	}
	s.timeShare = nanos / allNanos
	s.gasShare = gas / allGas

	// The sum of squared deviations from the group's mean is the sum of those
	// within each price and those of the prices' means.
	var within, between float64
	for _, g := range byPrice {
		g.mean = g.nanos / g.count
		between += g.count * (g.mean - s.meanNanos) * (g.mean - s.meanNanos)
	}
	for i := range rows {
		row := &rows[i]
		n := float64(row.Count)
		d := row.netMean - byPrice[row.priceKey()].mean
		// StdDev is the sample standard deviation, so this is the row's sum
		// of squared deviations from its own mean.
		within += (n-1)*row.StdDev*row.StdDev + n*d*d
	}
	total := within + between
	s.withinShare = within / total
	s.cv = math.NaN()
	if count > 1 && s.meanNanos > 0 {
		s.cv = math.Sqrt(total/(count-1)) / s.meanNanos
	}
	return s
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

// writeOpLatencyCSV writes one row per (opcode, gas) pair of report, then its
// rows for calls out of gas, creations finding their address taken, precompile
// runs, precompile calls out of gas, code deposits, transactions and parallel
// executor tasks. The mean is net of the clock reads. The standard
// deviation is written as recorded: the number of clock reads varies little
// within a row, so that removing them would hardly change it.
func writeOpLatencyCSV(out io.Writer, report opLatencyReport) error {
	w := csv.NewWriter(out)
	if err := w.Write([]string{"op", "gas", "count", "mean_ns", "stddev_ns", "cv", "mean_ns_per_gas", "log2_deviation"}); err != nil {
		return err
	}
	for _, rows := range [][]opLatencyRow{report.rows, report.callOutOfGasRows, report.collisionRows, report.precompileRows, report.precompileOutOfGasRows, report.codeDepositRows, report.txRows, report.taskRows} {
		for i := range rows {
			row := &rows[i]
			// Latency per gas is undefined for instructions that are free, such
			// as STOP, so the fields derived from it are left empty.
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
				row.name(),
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
	}
	w.Flush()
	return w.Error()
}

func formatFloat(v float64) string {
	return strconv.FormatFloat(v, 'g', -1, 64)
}
