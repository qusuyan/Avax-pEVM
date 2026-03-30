package repack

import (
	"fmt"

	"github.com/ava-labs/avalanchego/tests"
	"github.com/ava-labs/avalanchego/tests/reexecute"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/rlp"
)

type DecodedBlockResult struct {
	Block  *types.Block
	Height uint64
	Err    error
}

// CreateDecodedBlockChanFromLevelDB streams decoded blocks from the height-keyed
// LevelDB source without materializing the full range in memory.
func CreateDecodedBlockChanFromLevelDB(
	tc tests.TestContext,
	sourceDir string,
	startBlock uint64,
	endBlock uint64,
	chanSize int,
) (<-chan DecodedBlockResult, error) {
	blockChan, err := reexecute.CreateBlockChanFromLevelDB(tc, sourceDir, startBlock, endBlock, chanSize)
	if err != nil {
		return nil, err
	}

	decoded := make(chan DecodedBlockResult, chanSize)
	go func() {
		defer close(decoded)

		for result := range blockChan {
			if result.Err != nil {
				decoded <- DecodedBlockResult{Err: result.Err}
				return
			}
			var block types.Block
			if err := rlp.DecodeBytes(result.BlockBytes, &block); err != nil {
				decoded <- DecodedBlockResult{
					Height: result.Height,
					Err:    fmt.Errorf("decode block %d: %w", result.Height, err),
				}
				return
			}
			decoded <- DecodedBlockResult{
				Block:  &block,
				Height: result.Height,
			}
		}
	}()

	return decoded, nil
}
