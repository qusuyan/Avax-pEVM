package repack

import "fmt"

// basePolicyNames lists the non-tunable policies NewPolicyByName constructs
// directly; the cw_*/cross_worker tunables live in tunableConfigs. Keep it in
// sync with the switch below — it is the single source of truth tests enumerate
// (together with tunableConfigs) to assert interface conformance across every
// registered policy.
var basePolicyNames = []string{"sequential_fill", "conflict_aware", "very_bad"}

// NewPolicyByName constructs a packing policy by its registered name. Shared by
// the pack CLI and the offline replay harness so both resolve names the same way.
func NewPolicyByName(name string, constraints Constraints) (Policy, error) {
	switch name {
	case "sequential_fill":
		return NewSequentialFillPolicy(constraints)
	case "conflict_aware":
		return NewConflictAwarePolicy(constraints)
	case "very_bad":
		return NewVeryBadPolicy(constraints)
	default:
		if config, ok := tunableConfigs[name]; ok {
			return NewCrossWorkerTunablePolicy(constraints, config)
		}
		return nil, fmt.Errorf("unknown policy %q", name)
	}
}

// tunableConfigs registers the named cross-worker knob configurations explored
// in the utilization investigation. Each isolates one or more knobs from the
// brief so they can be measured against the baseline.
//
// Every one of them has the stranded-gap guard on, with the default tolerance
// (CrossWorkerTunableConfig.StrandedGasTolerance): none sets AllowStranding.
var tunableConfigs = map[string]CrossWorkerTunableConfig{
	// cw_baseline is the cross-worker baseline placement (ExecMinGap + ValMinGap) —
	// the former standalone CrossWorkerConflictPolicy, now a tunable config. The
	// tunable reproduces its placement exactly and additionally computes the
	// IBP/critical-chain metrics the old policy omitted.
	"cw_baseline": {PolicyName: "cw_baseline", Exec: ExecMinGap, Val: ValMinGap},

	// Knob B — validation worker selection.
	"cw_vlocal":     {PolicyName: "cw_vlocal", Exec: ExecMinGap, Val: ValSameWorker},              // B1 strict
	"cw_vlocalpref": {PolicyName: "cw_vlocalpref", Exec: ExecMinGap, Val: ValSameWorkerPreferred}, // B1 with cross-worker fallback

	// Knob A — exec worker selection (paired with the winning Val knob).
	"cw_bestfit":  {PolicyName: "cw_bestfit", Exec: ExecBestFit, Val: ValSameWorkerPreferred},
	"cw_worstfit": {PolicyName: "cw_worstfit", Exec: ExecWorstFit, Val: ValSameWorkerPreferred},

	// Knob C — selective deferral (paired with the winning Val knob).
	"cw_c1_10": {PolicyName: "cw_c1_10", Exec: ExecMinGap, Val: ValSameWorkerPreferred, GapDeferFrac: 0.10},
	"cw_c1_20": {PolicyName: "cw_c1_20", Exec: ExecMinGap, Val: ValSameWorkerPreferred, GapDeferFrac: 0.20},
	"cw_c1_30": {PolicyName: "cw_c1_30", Exec: ExecMinGap, Val: ValSameWorkerPreferred, GapDeferFrac: 0.30},
	"cw_c2":    {PolicyName: "cw_c2", Exec: ExecMinGap, Val: ValSameWorkerPreferred, DeferOversizedSingleton: true},

	// Emit-trigger knob: defer a no-fit candidate (keep the block open for
	// smaller stream candidates) instead of sealing the block, layered on the
	// winning Knob B. Probe size ≈ the gas it is still worth keeping the block
	// open to fill.
	"cw_fill21k":  {PolicyName: "cw_fill21k", Exec: ExecMinGap, Val: ValSameWorkerPreferred, MarkFullProbeGas: 21_000},
	"cw_fill100k": {PolicyName: "cw_fill100k", Exec: ExecMinGap, Val: ValSameWorkerPreferred, MarkFullProbeGas: 100_000},
	"cw_fill500k": {PolicyName: "cw_fill500k", Exec: ExecMinGap, Val: ValSameWorkerPreferred, MarkFullProbeGas: 500_000},

	// Emit-trigger probe under the relaxed (internally-consistent, may diverge
	// from the original chain) semantics: keep only per-sender nonce order, let
	// cross-sender state conflicts reorder. Recovers most of the fill gain that
	// the conflict-safe probe loses to hot-contract cascades.
	"cw_fillsender": {PolicyName: "cw_fillsender", Exec: ExecMinGap, Val: ValSameWorkerPreferred, MarkFullProbeGas: 21_000, ProbeTaint: ProbeTaintSender},
	// cw_fillsender_foldwaw is cw_fillsender but WAW-respecting (commutative deltas
	// gated as ordinary writes), for A/B-ing the deterministic executor on
	// skip-WAW vs respect-WAW blocks in the e2e benchmark.
	"cw_fillsender_foldwaw": {PolicyName: "cw_fillsender_foldwaw", Exec: ExecMinGap, Val: ValSameWorkerPreferred, MarkFullProbeGas: 21_000, ProbeTaint: ProbeTaintSender, FoldCommutative: true},
	"cw_fillsender100k":     {PolicyName: "cw_fillsender100k", Exec: ExecMinGap, Val: ValSameWorkerPreferred, MarkFullProbeGas: 100_000, ProbeTaint: ProbeTaintSender},

	// cross_worker is the recommended improved configuration the goal command
	// targets (-policy cross_worker). Currently Knob B (validation-local); the
	// emit-trigger probe (cw_fill*) is evaluated before being folded in here.
	"cross_worker": {PolicyName: "cross_worker", Exec: ExecMinGap, Val: ValSameWorkerPreferred},

	// --- IBP / scheduling-slack investigation (2026-06) ---
	// All layered on the V-local base (cross_worker). They isolate the two
	// design choices: exec-worker selection (Knob A revisited) and validation
	// placement (Knob B revisited).

	// Design choice 2 — exec placement. ExecLeastLoaded spreads aggressively;
	// ExecMinGapLoadTie keeps the idle-minimizing backfill but breaks ties toward
	// the emptier worker.
	"cw_exec_ll":    {PolicyName: "cw_exec_ll", Exec: ExecLeastLoaded, Val: ValSameWorkerPreferred},
	"cw_exec_lltie": {PolicyName: "cw_exec_lltie", Exec: ExecMinGapLoadTie, Val: ValSameWorkerPreferred},

	// Design choice 1 — validation placement. ValEarliest always commits as early
	// as possible (minimize downstream WAR/WAW floors); ValLocalElseEarliest keeps
	// V local but, when it must spill, spills to the earliest slot not the min-gap.
	"cw_val_early":      {PolicyName: "cw_val_early", Exec: ExecMinGap, Val: ValEarliest},
	"cw_val_localearly": {PolicyName: "cw_val_localearly", Exec: ExecMinGap, Val: ValLocalElseEarliest},

	// Both design choices together.
	"cw_lltie_localearly": {PolicyName: "cw_lltie_localearly", Exec: ExecMinGapLoadTie, Val: ValLocalElseEarliest},

	// --- delta-aware round (2026-06): combine the two knobs that flipped to wins
	// once the spurious coinbase WAW was removed (load-balanced exec + earliest V).
	"cw_ll_early":      {PolicyName: "cw_ll_early", Exec: ExecLeastLoaded, Val: ValEarliest},
	"cw_ll_localearly": {PolicyName: "cw_ll_localearly", Exec: ExecLeastLoaded, Val: ValLocalElseEarliest},

	// cross_worker_foldwaw = cross_worker but WAW-respecting (commutative deltas
	// gated as ordinary writes). Used to A/B the deterministic executor on
	// skip-WAW (cross_worker) vs respect-WAW (this) blocks.
	"cross_worker_foldwaw": {PolicyName: "cross_worker_foldwaw", Exec: ExecMinGap, Val: ValSameWorkerPreferred, FoldCommutative: true},

	// --- premature-seal investigation (2026-07) ---
	// cw_lazyopen keeps still-empty lanes in reserve for large-reservation
	// singletons: placement prefers already-opened lanes (earliest feasible
	// start) and opens the next empty lane only on a no-fit. See
	// doc/premature_seal_investigation.md.
	"cw_lazyopen": {PolicyName: "cw_lazyopen", Exec: ExecLazyOpen, Val: ValSameWorkerPreferred},
	// cw_lazyopen75 warm-starts the lazy opening with ceil(3W/4) lanes already
	// open, reserving the remaining quarter for large singletons — at W=2 all
	// lanes are open (no reserve).
	"cw_lazyopen75": {PolicyName: "cw_lazyopen75", Exec: ExecLazyOpen, Val: ValSameWorkerPreferred, LazyOpenWarmFrac: 0.75},
	// cw_lazyopen80 is the ceil(4W/5) warm start: one reserve lane fewer than
	// cw_lazyopen75 at W=8/12/16, and no reserve at all at W<=4.
	"cw_lazyopen80": {PolicyName: "cw_lazyopen80", Exec: ExecLazyOpen, Val: ValSameWorkerPreferred, LazyOpenWarmFrac: 0.80},
}
