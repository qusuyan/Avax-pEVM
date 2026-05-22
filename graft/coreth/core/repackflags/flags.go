// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

// Package repackflags exposes process-wide mutable flags that opt selected
// consensus checks out of state-transition and fee-state advancement so that
// offline repack tooling can speculatively execute transactions without
// triggering balance / nonce / value-transfer / fee-state assertions that
// only hold under normal block production.
//
// Production code paths read these flags; they must remain unset (default
// zero values) when assembling or validating real blocks.
package repackflags

// SkipRepackAccountChecks skips top-level sender balance, nonce, and value
// transfer checks while speculatively executing transactions for offline
// repacking. Normal block processing must leave this disabled.
var SkipRepackAccountChecks = false
