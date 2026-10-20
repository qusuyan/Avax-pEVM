package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"os"

	"github.com/ava-labs/avalanchego/database/leveldb"
	"github.com/ava-labs/avalanchego/utils/logging"
	"github.com/prometheus/client_golang/prometheus"
)

func main() {
	var dir string
	flag.StringVar(&dir, "db", "", "block DB dir")
	flag.Parse()
	if dir == "" {
		fmt.Println("usage: dump_range -db <dir>")
		os.Exit(2)
	}
	db, err := leveldb.New(dir, []byte(`{"readOnly":true}`), logging.NoLog{}, prometheus.NewRegistry())
	if err != nil {
		fmt.Printf("open: %v\n", err)
		os.Exit(1)
	}
	defer db.Close()

	iter := db.NewIterator()
	defer iter.Release()

	var (
		blockCount, schedCount, dagCount, otherCount uint64
		minH                                         uint64 = ^uint64(0)
		maxH, prevH, gaps                            uint64
		first                                        = true
	)
	for iter.Next() {
		key := iter.Key()
		if len(key) != 8 {
			if len(key) >= 4 && string(key[:4]) == "sch/" {
				schedCount++
				continue
			}
			if len(key) >= 4 && string(key[:4]) == "dag/" {
				dagCount++
				continue
			}
			otherCount++
			continue
		}
		h := binary.BigEndian.Uint64(key)
		blockCount++
		if h < minH {
			minH = h
		}
		if h > maxH {
			maxH = h
		}
		if !first && h != prevH+1 {
			gaps++
			if gaps <= 5 {
				fmt.Printf("  GAP: after %d next is %d (jump %d)\n", prevH, h, h-prevH)
			}
		}
		first = false
		prevH = h
	}
	if err := iter.Error(); err != nil {
		fmt.Printf("iter err: %v\n", err)
	}
	if blockCount == 0 {
		minH = 0
	}
	fmt.Printf("blocks=%d minHeight=%d maxHeight=%d gaps=%d scheduleKeys=%d dagKeys=%d otherKeys=%d\n",
		blockCount, minH, maxH, gaps, schedCount, dagCount, otherCount)
}
