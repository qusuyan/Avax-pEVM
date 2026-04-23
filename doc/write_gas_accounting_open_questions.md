# Write Gas Accounting Open Questions

This document tracks follow-up questions from `write_deferred_root_worker_gas_accounting_design.md` that are intentionally out of scope for the first research implementation.

## CREATE Size-Sensitive Commit Cost

The first implementation should keep `CREATE` and `CREATE2` deterministic commit accounting constant for simplicity.

Open question:

- Should a later version add a code-size component for `CREATE` / `CREATE2` commit accounting to reflect code byte retention, code hashing, or code metadata work?

## Root Hashing Gas Accounting

The first implementation should not charge deterministic worker gas for root hashing, trie updates, or trie database commit work. That work happens later during block validation and commit, not during the block execution phase the deterministic scheduler is trying to model.

Open question:

- To align consensus gas consumption and executor gas consumption, should root hashing gas accounting be separated from execution gas accounting, with a block gas limit based on the two combined?

The rough model would be:

```text
block gas limit applies to execution gas + root hashing gas
```

while deterministic worker scheduling would continue to use only the execution-side scheduler gas.
