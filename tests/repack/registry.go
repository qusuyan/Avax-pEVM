package repack

import "fmt"

// basePolicyNames lists the non-tunable policies NewPolicyByName constructs
// directly; the cross-worker configurations live in tunableConfigs. Keep it in
// sync with the switch below — it is the single source of truth tests enumerate
// (together with tunableConfigs) to assert interface conformance across every
// registered policy.
var basePolicyNames = []string{"sequential_fill"}

// NewPolicyByName constructs a packing policy by its registered name. Shared by
// the pack CLI and the offline replay harness so both resolve names the same way.
func NewPolicyByName(name string, constraints Constraints) (Policy, error) {
	switch name {
	case "sequential_fill":
		return NewSequentialFillPolicy(constraints)
	default:
		if config, ok := tunableConfigs[name]; ok {
			return NewCrossWorkerTunablePolicy(constraints, config)
		}
		return nil, fmt.Errorf("unknown policy %q", name)
	}
}

// tunableConfigs registers the named CrossWorkerTunablePolicy configurations.
var tunableConfigs = map[string]CrossWorkerTunableConfig{
	// cw_lazyopen75 keeps still-empty lanes in reserve for large-reservation
	// singletons: placement prefers already-opened lanes (earliest feasible
	// start) and opens the next empty lane only on a no-fit. It warm-starts the
	// lazy opening with ceil(3W/4) lanes already open, reserving the remaining
	// quarter for large singletons — at W=2 all lanes are open (no reserve).
	// Fully lazy opening (LazyOpenWarmFrac 0) rarely seals a block; floors
	// reset only at a seal, so RAW chains grow to the lane limit and pending
	// transactions pile up. Pre-opening most lanes lets blocks fill and seal,
	// while the reserved quarter still takes transactions with large gas
	// limits. The fraction 0.75 was chosen empirically.
	"cw_lazyopen75": {PolicyName: "cw_lazyopen75", LazyOpenWarmFrac: 0.75},
}
