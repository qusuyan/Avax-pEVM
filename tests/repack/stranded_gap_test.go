package repack

import (
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
)

// The stranded-gap guard (CrossWorkerTunableConfig.StrandedGasTolerance): the
// estimate it goes by, and what the policy does with it.

func TestStrandedGas(t *testing.T) {
	for _, tc := range []struct {
		name           string
		idleGas, slack uint64
		backfill       deferredRatio
		want           uint64
	}{
		// What backfills defers 1 gas for every 2 on the clock, so 20 gas of
		// slack pays for 40 gas of gap.
		{name: "slack pays for part of the gaps", idleGas: 400, slack: 20, backfill: deferredRatio{deferredGas: 400, clockGas: 800}, want: 360},
		{name: "slack pays for exactly the gaps", idleGas: 40, slack: 20, backfill: deferredRatio{deferredGas: 400, clockGas: 800}, want: 0},
		{name: "one gas of gap more than the slack pays for", idleGas: 41, slack: 20, backfill: deferredRatio{deferredGas: 400, clockGas: 800}, want: 1},
		{name: "slack pays for more than the gaps", idleGas: 400, slack: 300, backfill: deferredRatio{deferredGas: 400, clockGas: 800}, want: 0},
		{name: "no slack", idleGas: 400, slack: 0, backfill: deferredRatio{deferredGas: 400, clockGas: 800}, want: 400},
		{name: "no gaps", idleGas: 0, slack: 0, backfill: deferredRatio{deferredGas: 400, clockGas: 800}, want: 0},
		{name: "a ratio that defers nothing", idleGas: 400, slack: 0, backfill: deferredRatio{deferredGas: 0, clockGas: 800}, want: 0},
		{name: "the zero ratio", idleGas: 400, slack: 0, want: 0},
		// 1 * 3 / 2 pays for 1 gas, not 2.
		{name: "what the slack pays for rounds down", idleGas: 5, slack: 1, backfill: deferredRatio{deferredGas: 2, clockGas: 3}, want: 4},
		// slack * clockGas is 2^80 here.
		{name: "product over 64 bits", idleGas: 1 << 31, slack: 1 << 40, backfill: deferredRatio{deferredGas: 1 << 50, clockGas: 1 << 40}, want: 1 << 30},
		{name: "quotient over 64 bits", idleGas: 1 << 40, slack: 1 << 40, backfill: deferredRatio{deferredGas: 3, clockGas: 1 << 40}, want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := strandedGas(tc.idleGas, tc.slack, tc.backfill); got != tc.want {
				t.Fatalf("strandedGas(%d, %d, %+v) = %d, want %d", tc.idleGas, tc.slack, tc.backfill, got, tc.want)
			}
		})
	}
}

// strandBlock returns a block under construction with the given per-worker gas
// limit and one queue per task list.
func strandBlock(blockGasLimit uint64, queues ...[]queueEntry) *crossBlockState {
	block := newCrossBlockState(len(queues), blockGasLimit)
	for w, tasks := range queues {
		for _, task := range tasks {
			block.queues[w].insertTask(task)
		}
	}
	return &block
}

func TestNewlyStrandedGas(t *testing.T) {
	// What backfills is taken to defer 1 gas for every 2 it puts on the clock.
	half := deferredRatio{deferredGas: 1, clockGas: 2}
	for _, tc := range []struct {
		name          string
		block         *crossBlockState
		worker        int
		lo            uint64 // the candidate's floor
		req           execRequest
		queueGasLimit uint64
		backfill      deferredRatio
		wantStart     uint64
		want          uint64
	}{
		{
			// Worker 0 holds a chain up to 600 that deferred 300; worker 1 has
			// reached 200 and deferred 100. The next link of the chain cannot
			// start before 600. It no longer fits on worker 0 (600 + 280 + 300);
			// on worker 1 it does (600 + 280 + 100 = 980), 400 above that
			// worker's last task and with 20 gas of slack left, which pays for
			// 40 of the 400.
			name: "above every task, opening a gap under little slack",
			block: strandBlock(1_000,
				[]queueEntry{{startGas: 0, endGas: 600, txGasLimit: 700, deferredGas: 300}},
				[]queueEntry{{startGas: 0, endGas: 200, txGasLimit: 300, deferredGas: 100}},
			),
			worker: 1, lo: 600, req: execRequest{clockGas: 60, deferredGas: 30, txGasLimit: 280}, queueGasLimit: 1_000, backfill: half,
			wantStart: 600, want: 360,
		},
		{
			// The same candidate held back only to 250: a gap of 50 under 370
			// gas of slack.
			name: "above every task, opening a gap under plenty of slack",
			block: strandBlock(1_000,
				[]queueEntry{{startGas: 0, endGas: 600, txGasLimit: 700, deferredGas: 300}},
				[]queueEntry{{startGas: 0, endGas: 200, txGasLimit: 300, deferredGas: 100}},
			),
			worker: 1, lo: 250, req: execRequest{clockGas: 60, deferredGas: 30, txGasLimit: 280}, queueGasLimit: 1_000, backfill: half,
			wantStart: 250, want: 0,
		},
		{
			// A gap of 400 below a task reserved up to 850: 150 of slack pays
			// for 300, so 100 is stranded. The candidate takes 100 out of the
			// gap for 10 of the slack, which leaves 20 stranded: less.
			name: "into a gap, leaving less stranded",
			block: strandBlock(1_000, []queueEntry{
				{startGas: 0, endGas: 100, txGasLimit: 200, deferredGas: 50},
				{startGas: 500, endGas: 560, txGasLimit: 300, deferredGas: 30},
			}),
			worker: 0, lo: 0, req: execRequest{clockGas: 100, deferredGas: 10, txGasLimit: 150}, queueGasLimit: 1_000, backfill: half,
			wantStart: 100, want: 0,
		},
		{
			// The same gap, and a candidate that takes 10 out of it for 140 of
			// the slack: 390 of gap under 10 of slack, which pays for 20.
			// 370 stranded where 100 was.
			name: "into a gap, with a lot of deferred gas",
			block: strandBlock(1_000, []queueEntry{
				{startGas: 0, endGas: 100, txGasLimit: 200, deferredGas: 50},
				{startGas: 500, endGas: 560, txGasLimit: 300, deferredGas: 30},
			}),
			worker: 0, lo: 0, req: execRequest{clockGas: 10, deferredGas: 140, txGasLimit: 200}, queueGasLimit: 1_000, backfill: half,
			wantStart: 100, want: 270,
		},
		{
			// Its own reservation, 100 + 760 + 50, is what leaves little slack.
			name: "into a gap, with a large gas limit",
			block: strandBlock(1_000, []queueEntry{
				{startGas: 0, endGas: 100, txGasLimit: 200, deferredGas: 50},
				{startGas: 500, endGas: 560, txGasLimit: 300, deferredGas: 30},
			}),
			worker: 0, lo: 0, req: execRequest{clockGas: 100, deferredGas: 0, txGasLimit: 760}, queueGasLimit: 1_000, backfill: half,
			// 300 of gap under 90 of slack, which pays for 180: 120 where 100 was.
			wantStart: 100, want: 20,
		},
		{
			// The estimate does not look at what the block has deferred: the
			// first case with nothing deferred on either worker. The link
			// then also fits on worker 0, but worker 1 is what is asked about:
			// 400 of gap under 120 of slack, which pays for 240.
			name: "in a block that has deferred nothing",
			block: strandBlock(1_000,
				[]queueEntry{{startGas: 0, endGas: 600, txGasLimit: 700}},
				[]queueEntry{{startGas: 0, endGas: 200, txGasLimit: 300}},
			),
			worker: 1, lo: 600, req: execRequest{clockGas: 60, deferredGas: 30, txGasLimit: 280}, queueGasLimit: 1_000, backfill: half,
			wantStart: 600, want: 160,
		},
		{
			// The first case again, with backfill that defers a tenth as much:
			// 20 of slack pays for 400 of gap.
			name: "with backfill that defers little",
			block: strandBlock(1_000,
				[]queueEntry{{startGas: 0, endGas: 600, txGasLimit: 700, deferredGas: 300}},
				[]queueEntry{{startGas: 0, endGas: 200, txGasLimit: 300, deferredGas: 100}},
			),
			worker: 1, lo: 600, req: execRequest{clockGas: 60, deferredGas: 30, txGasLimit: 280}, queueGasLimit: 1_000,
			backfill:  deferredRatio{deferredGas: 1, clockGas: 20},
			wantStart: 600, want: 0,
		},
		{
			// An oversized transaction has widened the block to 2,000, and the
			// tasks on it are held to that: the worker's slack is 2,000 less
			// the 1,500 that the oversized one reserves, not what is left of
			// the candidate's own 1,000.
			name: "slack is measured against the widened block limit",
			block: strandBlock(2_000,
				[]queueEntry{{startGas: 0, endGas: 200, txGasLimit: 1_500, deferredGas: 100}},
			),
			worker: 0, lo: 600, req: execRequest{clockGas: 60, deferredGas: 30, txGasLimit: 280}, queueGasLimit: 1_000, backfill: half,
			wantStart: 600, want: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start, _, ok := tc.block.findGap(tc.worker, tc.lo, tc.req, tc.queueGasLimit)
			if !ok || start != tc.wantStart {
				t.Fatalf("findGap: start %d ok %v, want a placement at %d", start, ok, tc.wantStart)
			}
			if got := tc.block.newlyStrandedGas(tc.worker, start, tc.req, tc.queueGasLimit, tc.backfill); got != tc.want {
				t.Fatalf("newlyStrandedGas = %d, want %d", got, tc.want)
			}
		})
	}
}

// What newlyStrandedGas predicts for a placement is what strandedGas reports
// of the queue once the task is on it: the prediction of the queue's idle gas
// and highest reservation is exact.
func TestNewlyStrandedGasMatchesInsertion(t *testing.T) {
	const limit = 1_000_000
	slack := func(q *crossQueueState) uint64 {
		if q.reservedTo() >= limit {
			return 0
		}
		return limit - q.reservedTo()
	}
	backfill := deferredRatio{deferredGas: 26, clockGas: 100}
	rng := rand.New(rand.NewPCG(21, 4))
	checked, stranding := 0, 0
	for round := 0; round < 400; round++ {
		block := newCrossBlockState(1, limit)
		q := &block.queues[0]
		for n := 0; n < 40; n++ {
			req := execRequest{clockGas: 1 + rng.Uint64N(40_000)}
			req.deferredGas = rng.Uint64N(60_000) * uint64(rng.IntN(3)) / 2
			req.txGasLimit = req.clockGas + req.deferredGas + rng.Uint64N(200_000)
			lo := rng.Uint64N(limit)
			if rng.IntN(3) == 0 {
				lo = 0
			}
			start, _, ok := block.findGap(0, lo, req, limit)
			if !ok {
				continue
			}
			predicted := block.newlyStrandedGas(0, start, req, limit, backfill)
			before := strandedGas(q.idleGas(), slack(q), backfill)
			q.insertTask(queueEntry{startGas: start, endGas: start + req.clockGas, txGasLimit: req.txGasLimit, deferredGas: req.deferredGas})
			after := strandedGas(q.idleGas(), slack(q), backfill)
			var want uint64
			if after > before {
				want = after - before
			}
			if predicted != want {
				t.Fatalf("round %d: placing %+v at %d: predicted %d newly stranded, the queue went from %d to %d", round, req, start, predicted, before, after)
			}
			checked++
			if want > 0 {
				stranding++
			}
			// A validation task right behind it, as the policy places one.
			if end := start + req.clockGas; rng.IntN(2) == 0 {
				if vStart, _, ok := block.findValGap(nil, 0, end+1, limit, 0); ok && vStart == end+1 {
					q.insertTask(queueEntry{startGas: vStart, endGas: vStart + validationGasPerTx})
				}
			}
		}
	}
	if checked < 4_000 || stranding < 400 {
		t.Fatalf("%d placements checked, %d of them stranding: too few to mean anything", checked, stranding)
	}
}

// strandScenario builds, on a two-worker policy with 20M gas per worker, the
// block in which the next link of a chain strands a gap, and returns that
// link:
//
//	worker 0: the chain so far, two transactions back to back up to about 12M
//	          on the clock, which deferred 6M
//	worker 1: an independent transaction up to about 4M, which deferred 2M
//
// The link reads what the chain wrote, so it cannot start before about 12M. On
// worker 0 its 5.6M gas limit no longer fits there: 12M + 5.6M + 6M. On
// worker 1 it does, 12M + 5.6M + 2M, about 8M above that worker's last task
// and with about 0.4M of slack left. At the default ratio, 0.32 gas deferred
// for each gas on the clock, that slack pays for about 1.25M of the gap.
func strandScenario(t *testing.T, config CrossWorkerTunableConfig) (*CrossWorkerTunablePolicy, Candidate) {
	t.Helper()
	config.Exec, config.Val = ExecMinGap, ValSameWorker
	policy, err := NewCrossWorkerTunablePolicy(Constraints{Workers: 2, GasLimit: 20_000_000, LookaheadBatches: 1}, config)
	if err != nil {
		t.Fatalf("new policy: %v", err)
	}
	chain := AccessSet{"chain": {}}
	pushIncluded(t, policy, deferredCand(0, 9_000_000, 9_000_000, 3_000_000, nil, chain), "first link")
	pushIncluded(t, policy, deferredCand(1, 9_000_000, 9_000_000, 3_000_000, chain, chain), "second link")
	pushIncluded(t, policy, deferredCand(2, 6_000_000, 6_000_000, 2_000_000, nil, AccessSet{"other": {}}), "independent")
	if got := []uint64{policy.queues[0].maxEnd(), policy.queues[0].deferredGas, policy.queues[1].maxEnd(), policy.queues[1].deferredGas}; got[0] != 12_000_005 || got[1] != 6_000_000 || got[2] != 4_000_002 || got[3] != 2_000_000 {
		t.Fatalf("workers' clock ends and deferred gas: %v, want the chain on worker 0 and the independent transaction on worker 1", got)
	}
	return policy, deferredCand(3, 5_600_000, 1_800_000, 600_000, chain, chain)
}

// placedExec returns where the policy placed a candidate's execution task in
// the block under construction.
func placedExec(t *testing.T, policy *CrossWorkerTunablePolicy, seq uint64) Placement {
	t.Helper()
	for _, tx := range policy.placed {
		if tx.Candidate.Sequence == seq {
			return tx.Execute
		}
	}
	t.Fatalf("candidate %d is not in the block", seq)
	return Placement{}
}

// strandScenarioStranded is what placing strandScenario's link on worker 1
// strands at the default ratio. The link starts at 12,000,006. The gap below
// it is 8,000,004, on top of the 1 gas between the worker's first execution
// and its validation. Its reservation, 12,000,006 + 5,600,000 + 2,000,000,
// leaves 399,994 of slack, which pays for 399,994 / 0.32 = 1,249,981.
const strandScenarioStranded = 8_000_005 - 1_249_981

func TestStrandGuardDeclinesPlacementThatStrandsAGap(t *testing.T) {
	policy, link := strandScenario(t, CrossWorkerTunableConfig{})
	exec := execRequest{clockGas: 1_200_000, deferredGas: 600_000, txGasLimit: 5_600_000}
	// The rules allow the placement, on worker 1 only.
	if _, _, ok := policy.findGap(0, 12_000_006, exec, 20_000_000); ok {
		t.Fatalf("the link fits on worker 0")
	}
	start, _, ok := policy.findGap(1, 12_000_006, exec, 20_000_000)
	if !ok || start != 12_000_006 {
		t.Fatalf("the link on worker 1: start %d ok %v, want it to fit at 12,000,006", start, ok)
	}
	if got := policy.newlyStrandedGas(1, start, exec, 20_000_000, policy.backfill); got != strandScenarioStranded {
		t.Fatalf("placing the link strands %d, want %d", got, uint64(strandScenarioStranded))
	}

	var events []CrossWorkerDebugEvent
	policy.SetDebugHook(func(ev CrossWorkerDebugEvent) { events = append(events, ev) })
	res, err := policy.PushCandidate(link)
	if err != nil || res.CandidateIncluded || res.EmittedBlock != nil {
		t.Fatalf("the link: included=%v emitted=%v err=%v, want it deferred and the block left open", res.CandidateIncluded, res.EmittedBlock != nil, err)
	}
	if len(events) != 1 || events[0].Kind != CWDebugDefer || events[0].Reason != CWReasonStrand || events[0].Seq != 3 {
		t.Fatalf("events %+v, want one %q deferral of candidate 3", events, CWReasonStrand)
	}
	// Neither worker counts as full for it: the block goes on filling.
	if policy.queues[0].isFull || policy.queues[1].isFull {
		t.Fatalf("workers marked full: %v %v", policy.queues[0].isFull, policy.queues[1].isFull)
	}
	pushIncluded(t, policy, deferredCand(4, 6_000_000, 6_000_000, 2_000_000, nil, AccessSet{"another": {}}), "a later independent transaction")
	if got := placedExec(t, policy, 4); got.WorkerID != 1 || got.StartGas != 4_000_002 {
		t.Fatalf("the later transaction is at %+v, want it right above worker 1's last task", got)
	}
}

func TestAllowStrandingTakesEveryPlacementTheRulesAllow(t *testing.T) {
	policy, link := strandScenario(t, CrossWorkerTunableConfig{AllowStranding: true})
	var events []CrossWorkerDebugEvent
	policy.SetDebugHook(func(ev CrossWorkerDebugEvent) { events = append(events, ev) })
	pushIncluded(t, policy, link, "the link")
	if got := placedExec(t, policy, 3); got.WorkerID != 1 || got.StartGas != 12_000_006 {
		t.Fatalf("the link is at %+v, want it on worker 1 at 12,000,006", got)
	}
	if len(events) != 0 {
		t.Fatalf("events %+v, want none", events)
	}
}

// A placement is declined when it strands more than the tolerance, not when
// it strands exactly that much; and the tolerance is 500,000 unless set.
func TestStrandGuardTolerance(t *testing.T) {
	if DefaultStrandedGasTolerance != 500_000 {
		t.Fatalf("default tolerance %d, want 500,000", DefaultStrandedGasTolerance)
	}
	for _, tc := range []struct {
		name      string
		tolerance uint64
		wantTaken bool
	}{
		{name: "default", tolerance: 0, wantTaken: false},
		{name: "strictest", tolerance: 1, wantTaken: false},
		{name: "one gas under what it strands", tolerance: strandScenarioStranded - 1, wantTaken: false},
		{name: "exactly what it strands", tolerance: strandScenarioStranded, wantTaken: true},
		{name: "more than it strands", tolerance: strandScenarioStranded + 1, wantTaken: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy, link := strandScenario(t, CrossWorkerTunableConfig{StrandedGasTolerance: tc.tolerance})
			res, err := policy.PushCandidate(link)
			if err != nil || res.EmittedBlock != nil || res.CandidateIncluded != tc.wantTaken {
				t.Fatalf("the link: included=%v emitted=%v err=%v, want included=%v", res.CandidateIncluded, res.EmittedBlock != nil, err, tc.wantTaken)
			}
		})
	}
}

// The guard goes by what a placement adds to what is stranded on a worker, not
// by how much is stranded there once it is placed.
func TestStrandGuardCountsOnlyWhatAPlacementAdds(t *testing.T) {
	// A tolerance of exactly what the link strands, so that it is placed.
	policy, link := strandScenario(t, CrossWorkerTunableConfig{StrandedGasTolerance: strandScenarioStranded})
	pushIncluded(t, policy, link, "the link")
	// The next link starts right above the first one's validation, on the
	// same worker, which opens 1 more gas of gap there. The worker then has
	// 2 gas more stranded than the tolerance, of which this placement adds 1.
	chain := AccessSet{"chain": {}}
	pushIncluded(t, policy, deferredCand(4, 300_000, 200_000, 50_000, chain, chain), "the next link")
	if got := placedExec(t, policy, 4); got.WorkerID != 1 || got.StartGas != 13_200_009 {
		t.Fatalf("the next link is at %+v, want it on worker 1 right above the link", got)
	}
}

// The ratio the guard goes by is configured, 0.32 unless set, and has to be a
// usable one.
func TestBackfillDeferredRatio(t *testing.T) {
	if DefaultBackfillDeferredRatio != 0.32 {
		t.Fatalf("default ratio %v, want 0.32", DefaultBackfillDeferredRatio)
	}
	for _, tc := range []struct {
		name         string
		ratio        float64
		wantBackfill deferredRatio
		wantTaken    bool
	}{
		// 399,994 of slack pays for 1,249,981 of an 8M gap.
		{name: "default", ratio: 0, wantBackfill: deferredRatio{deferredGas: 320_000, clockGas: 1_000_000}, wantTaken: false},
		// For 799,988 of it.
		{name: "backfill that defers more", ratio: 0.5, wantBackfill: deferredRatio{deferredGas: 500_000, clockGas: 1_000_000}, wantTaken: false},
		// For 9,999,850: all of it.
		{name: "backfill that defers little", ratio: 0.04, wantBackfill: deferredRatio{deferredGas: 40_000, clockGas: 1_000_000}, wantTaken: true},
		// For 7,999,880, which strands 125: within the tolerance.
		{name: "backfill that the slack almost pays for", ratio: 0.05, wantBackfill: deferredRatio{deferredGas: 50_000, clockGas: 1_000_000}, wantTaken: true},
		{name: "rounded to a millionth", ratio: 0.2600004, wantBackfill: deferredRatio{deferredGas: 260_000, clockGas: 1_000_000}, wantTaken: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy, link := strandScenario(t, CrossWorkerTunableConfig{BackfillDeferredRatio: tc.ratio})
			if policy.backfill != tc.wantBackfill {
				t.Fatalf("backfill ratio %+v, want %+v", policy.backfill, tc.wantBackfill)
			}
			res, err := policy.PushCandidate(link)
			if err != nil || res.EmittedBlock != nil || res.CandidateIncluded != tc.wantTaken {
				t.Fatalf("the link: included=%v emitted=%v err=%v, want included=%v", res.CandidateIncluded, res.EmittedBlock != nil, err, tc.wantTaken)
			}
		})
	}
	constraints := Constraints{Workers: 2, GasLimit: 20_000_000, LookaheadBatches: 1}
	for _, ratio := range []float64{-0.26, math.NaN(), math.Inf(1), 1e-7, 1e7} {
		if _, err := NewCrossWorkerTunablePolicy(constraints, CrossWorkerTunableConfig{BackfillDeferredRatio: ratio}); err == nil {
			t.Fatalf("ratio %v: no error", ratio)
		}
	}
	for _, ratio := range []float64{1e-6, 1e6} {
		if _, err := NewCrossWorkerTunablePolicy(constraints, CrossWorkerTunableConfig{BackfillDeferredRatio: ratio}); err != nil {
			t.Fatalf("ratio %v: %v", ratio, err)
		}
	}
	// With the guard off the ratio is not used: nothing counts as stranded.
	off, err := NewCrossWorkerTunablePolicy(constraints, CrossWorkerTunableConfig{AllowStranding: true})
	if err != nil {
		t.Fatalf("new policy: %v", err)
	}
	if off.backfill != (deferredRatio{}) {
		t.Fatalf("backfill ratio %+v with the guard off, want the zero ratio", off.backfill)
	}
}

// The guard goes by a ratio that is configured, not by what the block has
// deferred: it declines a placement that opens a gap under little slack in a
// block that defers nothing at all. No gap can actually be stranded there.
//
// Lane 0 is taken up to 14M. Lane 1 holds a writer up to 12M and a reader of
// it up to 15M. Lane 2 has reached 4M. Another reader of the writer cannot
// start before 12M, and with its 7.9M gas limit the only place for it is on
// lane 2, 8M above that lane's last task and with 0.1M of slack.
func TestStrandGuardActsBeforeAnythingIsDeferred(t *testing.T) {
	for _, tc := range []struct {
		name           string
		allowStranding bool
		wantTaken      bool
	}{
		{name: "guard on", wantTaken: false},
		{name: "guard off", allowStranding: true, wantTaken: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy, err := NewCrossWorkerTunablePolicy(Constraints{Workers: 3, GasLimit: 20_000_000, LookaheadBatches: 1},
				CrossWorkerTunableConfig{Exec: ExecLazyOpen, Val: ValSameWorkerPreferred, LazyOpenWarmFrac: 1, AllowStranding: tc.allowStranding})
			if err != nil {
				t.Fatalf("new policy: %v", err)
			}
			k := AccessSet{"k": {}}
			pushIncluded(t, policy, deferredCand(0, 14_000_000, 14_000_000, 0, nil, AccessSet{"a": {}}), "lane 0")
			pushIncluded(t, policy, deferredCand(1, 12_000_000, 12_000_000, 0, nil, k), "writer")
			pushIncluded(t, policy, deferredCand(2, 4_000_000, 4_000_000, 0, nil, AccessSet{"b": {}}), "lane 2")
			pushIncluded(t, policy, deferredCand(3, 3_000_000, 3_000_000, 0, k, nil), "first reader")
			for w, wantEnd := range []uint64{14_000_002, 15_000_005, 4_000_002} {
				if got := policy.queues[w].maxEnd(); got != wantEnd {
					t.Fatalf("lane %d ends at %d, want %d", w, got, wantEnd)
				}
			}
			var events []CrossWorkerDebugEvent
			policy.SetDebugHook(func(ev CrossWorkerDebugEvent) { events = append(events, ev) })
			res, err := policy.PushCandidate(deferredCand(4, 7_900_000, 1_000_000, 0, k, nil))
			if err != nil || res.EmittedBlock != nil || res.CandidateIncluded != tc.wantTaken {
				t.Fatalf("second reader: included=%v emitted=%v err=%v, want included=%v", res.CandidateIncluded, res.EmittedBlock != nil, err, tc.wantTaken)
			}
			if tc.wantTaken {
				if got := placedExec(t, policy, 4); got.WorkerID != 2 || got.StartGas != 12_000_003 {
					t.Fatalf("second reader is at %+v, want it on lane 2 at 12,000,003", got)
				}
				return
			}
			if len(events) != 1 || events[0].Kind != CWDebugDefer || events[0].Reason != CWReasonStrand {
				t.Fatalf("events %+v, want one %q deferral", events, CWReasonStrand)
			}
		})
	}
}

// With the guard on, ExecLazyOpen takes, of the lanes that offer the same
// start, the one where the placement opens the smallest gap. Without it, the
// lowest lane.
func TestStrandGuardLazyOpenBreaksTiesBySmallestGap(t *testing.T) {
	for _, tc := range []struct {
		name           string
		allowStranding bool
		wantWorker     int
	}{
		// The reader cannot start before its writer's validation, at about
		// 5M. Lanes 0 and 1 end at about 1M and 3M; lane 2 holds the writer.
		{name: "guard on", wantWorker: 2},
		{name: "guard off", allowStranding: true, wantWorker: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy, err := NewCrossWorkerTunablePolicy(Constraints{Workers: 3, GasLimit: 20_000_000, LookaheadBatches: 1},
				CrossWorkerTunableConfig{Exec: ExecLazyOpen, Val: ValSameWorkerPreferred, LazyOpenWarmFrac: 1, AllowStranding: tc.allowStranding})
			if err != nil {
				t.Fatalf("new policy: %v", err)
			}
			pushIncluded(t, policy, deferredCand(0, 1_000_000, 1_000_000, 0, nil, AccessSet{"a": {}}), "lane 0")
			pushIncluded(t, policy, deferredCand(1, 3_000_000, 3_000_000, 0, nil, AccessSet{"b": {}}), "lane 1")
			pushIncluded(t, policy, deferredCand(2, 5_000_000, 5_000_000, 0, nil, AccessSet{"k": {}}), "writer")
			for w, wantEnd := range []uint64{1_000_002, 3_000_002, 5_000_002} {
				if got := policy.queues[w].maxEnd(); got != wantEnd {
					t.Fatalf("lane %d ends at %d, want %d", w, got, wantEnd)
				}
			}
			pushIncluded(t, policy, deferredCand(3, 1_000_000, 1_000_000, 0, AccessSet{"k": {}}, nil), "reader")
			if got := placedExec(t, policy, 3); got.WorkerID != tc.wantWorker || got.StartGas != 5_000_003 {
				t.Fatalf("the reader is at %+v, want it at 5,000,003 on lane %d", got, tc.wantWorker)
			}
		})
	}
}

// A position that the guard declines does not rule out its worker: the search
// goes on to the next position up.
//
// The worker holds a task up to 1M and one from 6M to 7M that is reserved up
// to 13M: 5M of gaps under 7M of slack. The candidate defers 6.9M. In the gap,
// at 1M, it would raise the upper task's reservation to 19.9M and leave 0.1M
// of slack for 4.9M of gaps; at the default ratio that pays for 384,615.
// Above every task, at 7M, it is its own reservation, 15M, that counts, and
// nothing is stranded.
func TestStrandGuardLooksPastADeclinedPosition(t *testing.T) {
	for _, tc := range []struct {
		name           string
		allowStranding bool
		wantStart      uint64
	}{
		{name: "guard on", wantStart: 7_000_000},
		{name: "guard off", allowStranding: true, wantStart: 1_000_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy, err := NewCrossWorkerTunablePolicy(Constraints{Workers: 1, GasLimit: 20_000_000, LookaheadBatches: 1},
				CrossWorkerTunableConfig{Exec: ExecMinGap, Val: ValSameWorker, AllowStranding: tc.allowStranding})
			if err != nil {
				t.Fatalf("new policy: %v", err)
			}
			q := &policy.queues[0]
			q.insertTask(queueEntry{startGas: 0, endGas: 1_000_000, txGasLimit: 2_000_000, deferredGas: 500_000})
			q.insertTask(queueEntry{startGas: 6_000_000, endGas: 7_000_000, txGasLimit: 6_500_000, deferredGas: 500_000})

			exec := execRequest{clockGas: 100_000, deferredGas: 6_900_000, txGasLimit: 7_000_000}
			backfill := deferredRatio{deferredGas: 260_000, clockGas: 1_000_000}
			if start, _, ok := policy.findGap(0, 0, exec, 20_000_000); !ok || start != 1_000_000 {
				t.Fatalf("first position %d ok %v, want the gap at 1,000,000", start, ok)
			}
			if got := policy.newlyStrandedGas(0, 1_000_000, exec, 20_000_000, backfill); got != 4_900_000-384_615 {
				t.Fatalf("the position in the gap strands %d, want 4,515,385", got)
			}
			if got := policy.newlyStrandedGas(0, 7_000_000, exec, 20_000_000, backfill); got != 0 {
				t.Fatalf("the position above every task strands %d, want nothing", got)
			}

			var events []CrossWorkerDebugEvent
			policy.SetDebugHook(func(ev CrossWorkerDebugEvent) { events = append(events, ev) })
			pushIncluded(t, policy, deferredCand(0, 7_000_000, 7_000_000, 6_900_000, nil, AccessSet{"x": {}}), "the candidate")
			if got := placedExec(t, policy, 0); got.StartGas != tc.wantStart {
				t.Fatalf("the candidate is at %+v, want it at %d", got, tc.wantStart)
			}
			if len(events) != 0 {
				t.Fatalf("events %+v, want none: the candidate was placed", events)
			}
		})
	}
}

// With the guard as strict as it goes, every policy configuration still emits
// blocks that respect the workers' gas limits and dependency order, and still
// gets every transaction into a block.
func TestStrandGuardKeepsBlocksValidAndPacksEverything(t *testing.T) {
	const workers = 3
	constraints, err := NormalizeConstraints(Constraints{Workers: workers, GasLimit: 20_000_000, LookaheadBatches: 1000})
	if err != nil {
		t.Fatalf("constraints: %v", err)
	}
	totalStrands := 0
	for name, config := range tunableConfigs {
		for _, tolerance := range []uint64{1, DefaultStrandedGasTolerance} {
			t.Run(fmt.Sprintf("%s/tolerance %d", name, tolerance), func(t *testing.T) {
				config.StrandedGasTolerance = tolerance
				policy, err := NewCrossWorkerTunablePolicy(constraints, config)
				if err != nil {
					t.Fatalf("new policy: %v", err)
				}
				strands := 0
				policy.SetDebugHook(func(ev CrossWorkerDebugEvent) {
					if ev.Reason == CWReasonStrand {
						strands++
					}
				})
				rng := rand.New(rand.NewPCG(41, 6))
				var candidates []Candidate
				for seq := uint64(0); seq < 400; seq++ {
					gasUsed := 21_000 + rng.Uint64N(2_000_000)
					deferredGas := (gasUsed - 21_000) * rng.Uint64N(91) / 100
					gasLimit := gasUsed + rng.Uint64N(5_000_000)
					// A few hot keys, so that chains of dependent transactions
					// run up the workers' clocks.
					read, write := AccessSet{}, AccessSet{}
					if rng.IntN(2) == 0 {
						k := fmt.Sprintf("k%d", rng.IntN(3))
						read[k], write[k] = struct{}{}, struct{}{}
					}
					candidates = append(candidates, deferredCand(seq, gasLimit, gasUsed, deferredGas, read, write))
				}
				blocks := packAll(t, policy, candidates)
				packed := 0
				for _, block := range blocks {
					requireWorkerGasLimits(t, block, workers)
					requireDependencyFloors(t, block)
					packed += len(block.Txs)
				}
				if packed != len(candidates) {
					t.Fatalf("packed %d of %d candidates", packed, len(candidates))
				}
				totalStrands += strands
			})
		}
	}
	if totalStrands == 0 {
		t.Fatalf("the guard declined nothing in any configuration: the streams do not exercise it")
	}
}

// The seal probe counts a deferral by the guard under its own reason, not as a
// candidate that fits nowhere.
func TestSealProbeCountsStrandDeferrals(t *testing.T) {
	constraints, err := NormalizeConstraints(Constraints{Workers: 2, GasLimit: 20_000_000, LookaheadBatches: 1000})
	if err != nil {
		t.Fatalf("constraints: %v", err)
	}
	// strandScenario as a captured stream, for the configuration it uses.
	policy, err := NewPolicyByName("cw_vlocal", constraints)
	if err != nil {
		t.Fatalf("policy: %v", err)
	}
	const chain, other = 1, 2
	events := []CaptureEvent{
		{Batch: &BatchHeader{Height: 1000, SourceTxs: 4}},
		{Candidate: &CandidateRecord{Sequence: 0, BatchID: 1000, GasLimit: 9_000_000, SchedulerGas: 9_000_000, DeferredGas: 3_000_000, ReceiptGas: 9_000_000, SenderHash: 1, WriteKeys: []uint64{chain}}},
		{Candidate: &CandidateRecord{Sequence: 1, BatchID: 1000, GasLimit: 9_000_000, SchedulerGas: 9_000_000, DeferredGas: 3_000_000, ReceiptGas: 9_000_000, SenderHash: 2, ReadKeys: []uint64{chain}, WriteKeys: []uint64{chain}}},
		{Candidate: &CandidateRecord{Sequence: 2, BatchID: 1000, GasLimit: 6_000_000, SchedulerGas: 6_000_000, DeferredGas: 2_000_000, ReceiptGas: 6_000_000, SenderHash: 3, WriteKeys: []uint64{other}}},
		{Candidate: &CandidateRecord{Sequence: 3, BatchID: 1000, GasLimit: 5_600_000, SchedulerGas: 1_800_000, DeferredGas: 600_000, ReceiptGas: 1_800_000, SenderHash: 4, ReadKeys: []uint64{chain}, WriteKeys: []uint64{chain}}},
	}
	res, err := ReplaySealProbe(events, policy, constraints, 1000, ReplayOptions{})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	var strand, noFit, txs int
	for _, block := range res.Blocks {
		strand += block.DeferStrand
		noFit += block.DeferNoFitExec
		txs += block.TxCount
	}
	if strand == 0 || noFit != 0 {
		t.Fatalf("%d strand deferrals and %d no-fit deferrals, want the link's deferral counted as a strand", strand, noFit)
	}
	if txs != 4 || len(res.Blocks) != 2 {
		t.Fatalf("%d transactions in %d blocks, want the link in a second block", txs, len(res.Blocks))
	}
}
