// Command verify_nonce checks that every emitted repacked block keeps each
// sender's transactions in strictly increasing nonce order (the one validity
// rule that survives the relaxed "may diverge from the original chain"
// semantics). A violation would mean the block is rejectable by a real
// validator.
package main

import (
	"flag"
	"fmt"
	"math/big"
	"os"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/ava-labs/avalanchego/database/leveldb"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm"
	"github.com/ava-labs/avalanchego/tests/reexecute"
	"github.com/ava-labs/avalanchego/utils/logging"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/rlp"
)

func main() {
	var (
		dbDir   string
		start   uint64
		end     uint64
		chainID uint64
	)
	flag.StringVar(&dbDir, "db", "", "Repacked block leveldb directory.")
	flag.Uint64Var(&start, "start", 1, "First block height (inclusive).")
	flag.Uint64Var(&end, "end", 0, "Last block height (inclusive); 0 = scan until missing.")
	flag.Uint64Var(&chainID, "chain-id", 43114, "Chain ID for sender recovery (Avalanche C-Chain mainnet).")
	flag.Parse()

	evm.RegisterAllLibEVMExtras()

	db, err := leveldb.New(dbDir, nil, logging.NoLog{}, prometheus.NewRegistry())
	if err != nil {
		fmt.Fprintln(os.Stderr, "open db:", err)
		os.Exit(1)
	}
	defer db.Close()

	signer := types.LatestSignerForChainID(new(big.Int).SetUint64(chainID))

	var blocks, txs, violations uint64
	for h := start; end == 0 || h <= end; h++ {
		raw, err := db.Get(reexecute.BlockKey(h))
		if err != nil {
			break // missing height ends the scan
		}
		block := new(types.Block)
		if err := rlp.DecodeBytes(raw, block); err != nil {
			fmt.Fprintf(os.Stderr, "decode block %d: %v\n", h, err)
			os.Exit(1)
		}
		blocks++
		lastNonce := make(map[string]uint64)
		seen := make(map[string]bool)
		for i, tx := range block.Transactions() {
			txs++
			from, err := types.Sender(signer, tx)
			if err != nil {
				fmt.Fprintf(os.Stderr, "block %d tx %d: sender recovery failed: %v\n", h, i, err)
				continue
			}
			key := from.Hex()
			if seen[key] && tx.Nonce() <= lastNonce[key] {
				violations++
				if violations <= 20 {
					fmt.Printf("VIOLATION block %d tx %d sender %s nonce %d <= prior %d\n",
						h, i, key, tx.Nonce(), lastNonce[key])
				}
			}
			seen[key] = true
			lastNonce[key] = tx.Nonce()
		}
	}
	fmt.Printf("scanned %d blocks, %d txs, per-sender nonce-order violations: %d\n", blocks, txs, violations)
	if violations > 0 {
		os.Exit(2)
	}
}
