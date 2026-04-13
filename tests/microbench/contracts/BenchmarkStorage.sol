// SPDX-License-Identifier: BSD 3-Clause
pragma solidity ^0.8.21;

/**
 * @dev BenchmarkStorage is a microbenchmark contract for evaluating parallel
 * transaction execution.
 *
 * It provides three storage access patterns with tunable slot IDs so the Go
 * benchmark harness can control which storage cells each transaction touches
 * and thereby set a precise conflict rate between concurrent transactions.
 *
 * Slot layout: `_slots` is a mapping(uint256 => uint256) at storage position 0.
 * The EVM storage key for logical slot k is keccak256(abi.encode(k, uint256(0))).
 * Two transactions conflict when they access the same logical slot ID.
 */
contract BenchmarkStorage {
    mapping(uint256 => uint256) private _slots;

    /**
     * @dev Write `value` to each slot in `slotIds`.
     *      Uses a direct SSTORE per slot and does not perform an explicit SLOAD
     *      in contract code. However, EVM gas accounting for SSTORE still reads
     *      the current and committed slot values, so this is not a truly pure
     *      write path at the state-engine level.
     *
     *      This pattern still produces logical write-write conflicts when
     *      multiple transactions target the same slot ID. Under last-writer-wins
     *      semantics this does not cause parallel retries, but does stress the
     *      write-set merge path.
     *
     * Minimum gas: 21_000 + numSlots * 22_100  (cold SSTORE to zero → non-zero)
     */
    function writeSlots(
        uint256[] calldata slotIds,
        uint256 value
    ) external payable {
        for (uint256 i = 0; i < slotIds.length; i++) {
            uint256 slotId = slotIds[i];
            assembly ("memory-safe") {
                // mapping key slot = keccak256(abi.encode(slotId, _slots.slot))
                mstore(0x00, slotId)
                mstore(0x20, _slots.slot)
                sstore(keccak256(0x00, 0x40), value)
            }
        }
    }

    /**
     * @dev Add `delta` to each slot in `slotIds` (SLOAD then SSTORE).
     *      Produces true read-write conflicts: a transaction that reads a slot
     *      will fail parallel read-set validation if another transaction commits
     *      a write to the same slot first, causing a retry.
     *
     * Minimum gas: 21_000 + numSlots * (2_100 + 22_100)  (cold SLOAD + cold SSTORE)
     */
    function incrementSlots(
        uint256[] calldata slotIds,
        uint256 delta
    ) external payable {
        for (uint256 i = 0; i < slotIds.length; i++) {
            _slots[slotIds[i]] += delta;
        }
    }

    /**
     * @dev Return the sum of slot values for `slotIds`. Read-only.
     *      Useful for pure-read benchmarks and verifying slot state.
     *
     * Minimum gas: 21_000 + numSlots * 2_100  (cold SLOAD)
     */
    function readSlots(
        uint256[] calldata slotIds
    ) external payable returns (uint256 sum) {
        for (uint256 i = 0; i < slotIds.length; i++) {
            sum += _slots[slotIds[i]];
        }
    }
}
