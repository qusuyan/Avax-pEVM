#!/usr/bin/env bash
#
# Compiles BenchmarkStorage.sol and regenerates BenchmarkStorage.bindings.go.
# Requires solc (cancun support) and Go in PATH.
# In the AvalancheGo dev environment, run from within the Nix shell.

set -euo pipefail

if ! command -v solc &> /dev/null; then
  echo "Error: solc not found. Run this command from the Nix shell or install solc."
  exit 1
fi

CONTRACTS_DIR="$(dirname "$0")"
TEMPDIR=$(mktemp -d)

cleanup() {
  rm -rf "${TEMPDIR}"
}
trap cleanup EXIT

CONTRACT_NAME="BenchmarkStorage"

echo "Compiling ${CONTRACT_NAME}.sol..."
solc --evm-version="cancun" --abi --bin --overwrite -o "${TEMPDIR}" \
  "${CONTRACTS_DIR}/${CONTRACT_NAME}.sol"

echo "Generating Go bindings..."
go run github.com/ava-labs/libevm/cmd/abigen@v1.13.14-0.2.0.release \
  --bin="${TEMPDIR}/${CONTRACT_NAME}.bin" \
  --abi="${TEMPDIR}/${CONTRACT_NAME}.abi" \
  --type "${CONTRACT_NAME}" \
  --pkg=contracts \
  --out="${CONTRACTS_DIR}/${CONTRACT_NAME}.bindings.go"

echo "Generated ${CONTRACT_NAME}.bindings.go"
