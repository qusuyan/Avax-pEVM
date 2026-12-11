package repack

import (
	"os"
	"testing"
)

// TestMain runs the package's tests with 1-gas validate tasks, the width their
// hand-computed gas positions and limits were written for. Tests of the width
// that schedules are laid out with set it themselves; see withValidationGas.
func TestMain(m *testing.M) {
	validationGasPerTx = 1
	os.Exit(m.Run())
}

// withValidationGas lays schedules out with validate tasks of the given width
// for the rest of the test. The package's tests do not run in parallel.
func withValidationGas(t *testing.T, gas uint64) {
	t.Helper()
	prev := validationGasPerTx
	validationGasPerTx = gas
	t.Cleanup(func() { validationGasPerTx = prev })
}
