// Copyright (C) 2019, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package qmdb

import (
	ffi "github.com/qusuyan/qmdb-ffi"

	"github.com/ava-labs/libevm/log"
)

func init() {
	if err := ffi.StartMetrics(); err != nil {
		log.Crit("starting qmdb metrics", "error", err)
	}
}
