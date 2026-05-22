package main

import (
	"flag"
	"fmt"
	"math/big"
	"os"

	"github.com/ava-labs/avalanchego/database/leveldb"
	"github.com/ava-labs/avalanchego/graft/coreth/plugin/evm"
	"github.com/ava-labs/avalanchego/tests/reexecute"
	"github.com/ava-labs/avalanchego/utils/logging"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/rlp"
	"github.com/prometheus/client_golang/prometheus"
)

func init() {
	evm.RegisterAllLibEVMExtras()
}

func main() {
	var (
		dir    string
		height uint64
		focus  int
	)
	flag.StringVar(&dir, "db", "", "block DB dir")
	flag.Uint64Var(&height, "height", 0, "block height")
	flag.IntVar(&focus, "focus", -1, "focus address (filter by sender of focus tx index)")
	flag.Parse()
	if dir == "" || height == 0 {
		fmt.Println("usage: dump_block -db <dir> -height <h> [-focus <txIndex>]")
		os.Exit(2)
	}

	db, err := leveldb.New(dir, nil, logging.NoLog{}, prometheus.NewRegistry())
	if err != nil {
		fmt.Printf("open: %v\n", err)
		os.Exit(1)
	}
	defer db.Close()

	bytes, err := db.Get(reexecute.BlockKey(height))
	if err != nil {
		fmt.Printf("get block: %v\n", err)
		os.Exit(1)
	}
	block := new(types.Block)
	if err := rlp.DecodeBytes(bytes, block); err != nil {
		fmt.Printf("decode: %v\n", err)
		os.Exit(1)
	}

	chainID := big.NewInt(43114)
	signer := types.LatestSignerForChainID(chainID)
	var focusFrom string
	if focus >= 0 && focus < len(block.Transactions()) {
		from, _ := types.Sender(signer, block.Transactions()[focus])
		focusFrom = from.Hex()
		fmt.Printf("Focus tx %d: from=%s nonce=%d\n", focus, focusFrom, block.Transactions()[focus].Nonce())
	}
	for i, tx := range block.Transactions() {
		from, err := types.Sender(signer, tx)
		if err != nil {
			fmt.Printf("Txn %d: tx=%s err=%v\n", i, tx.Hash().Hex(), err)
			continue
		}
		if focusFrom != "" && from.Hex() != focusFrom {
			continue
		}
		toStr := "<create>"
		if tx.To() != nil {
			toStr = tx.To().Hex()
		}
		fmt.Printf("Txn %d: tx=%s from=%s to=%s nonce=%d gas=%d datalen=%d\n", i, tx.Hash().Hex(), from.Hex(), toStr, tx.Nonce(), tx.Gas(), len(tx.Data()))
	}
}
