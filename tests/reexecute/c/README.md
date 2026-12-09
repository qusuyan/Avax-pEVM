# C-Chain Re-Execution Benchmark

The C-Chain benchmarks support re-executing a range of mainnet C-Chain blocks against a provided snapshot of the current state as of some initial state.

Benchmarks can be invoked by running `./scripts/run_task.sh test-cchain-reexecution` or `./scripts/benchmark_cchain_range.sh`.

## Prerequisites

Configuring your AvalancheGo dev environment requires:

- Nix
- AWS Credentials
- Prometheus Credentials

### Nix Shell
To install Nix, refer to the AvalancheGo [flake.nix](../../../flake.nix) file for installation instructions.

To set up your shell environment, run:

```bash
nix develop
```

### AWS Access
This walkthrough assumes AWS access to the S3 bucket `s3://avalanchego-bootstrap-testing` in the Ava Labs Experimental Account in `us-east-2`.

To authenticate metrics collection (disabled by default), provide the Prometheus credentials referenced in the e2e [README](../../e2e/README.md#monitoring).

Okta -> AWS Access Portal -> Experimental -> Access Keys

```bash
export AWS_ACCESS_KEY_ID=<AWS_ACCESS_KEY_ID>
export AWS_SECRET_ACCESS_KEY=<AWS_SECRET_ACCESS_KEY>
export AWS_SESSION_TOKEN=<AWS_SESSION_TOKEN>
```

Note: the AWS Access Keys page provides the above credentials, but does not include setting the region parameter. To access the bucket, set the region via:

```bash
export AWS_REGION=us-east-2
```

### Metrics Collection

If running locally, metrics collection can be customized via the following **environment variables**:

- `METRICS_SERVER_ENABLED`: starts a Prometheus server exporting VM metrics.
- `METRICS_SERVER_PORT`: if set, determines the port the Prometheus server will listen to (set to `0` by default).
- `METRICS_COLLECTOR_ENABLED`: starts a Prometheus collector. If `METRICS_SERVER_ENABLED` is not set, enabling the collector implicitly sets `METRICS_SERVER_ENABLED` to `true`.

When utilizing the metrics collector feature, follow the instructions in the e2e [README](../../e2e/README.md#monitoring) to set the required Prometheus environment variables.

Running the re-execution test in CI will implicitly set `METRICS_COLLECTOR_ENABLED: ${{ inputs.prometheus-username != '' }}` if Prometheus credentials are provided.

## Quick Start

Let's run the default benchmark to get started. Make sure that you have completed the [Prerequisites](#prerequisites) section because it is required to copy the data from S3.

### Using Predefined Tests

Run the script with `help` as the test name to see available tests:

```bash
./scripts/benchmark_cchain_range.sh help
```

To run a predefined test:
```bash
./scripts/benchmark_cchain_range.sh hashdb-101-250k
```

These tests automatically download the required data from S3 and run the benchmark with the appropriate configuration.

### Using Custom Parameters

For custom benchmark runs, provide S3 sources or local paths via environment variables:

```bash
# Export env vars that you want to be available to all future script invocations
export EXECUTION_DATA_DIR=$HOME/.reexecute-cchain/default
BLOCK_DIR_SRC=cchain-mainnet-blocks-1m-ldb CURRENT_STATE_DIR_SRC=cchain-current-state-hashdb-full-100 START_BLOCK=101 END_BLOCK=250000 ./scripts/benchmark_cchain_range.sh
```

This performs the following steps:

1. Copy a block database into `$EXECUTION_DATA_DIR/blocks` (first 1m blocks)
2. Copy the current state as of the default task's initial height into `$EXECUTION_DATA_DIR/current-state` (state as of height 100) using the VM's default config (hashdb full)
3. Build and execute a Golang Benchmark a single time to execute the default block range (block range [101, 250k])

The final output displays the top-level metrics from the benchmark run, which is simply mgas/s for the C-Chain:

```
[09-02|16:25:21.481] INFO vm-executor c/vm_reexecute_test.go:383 executing block {"height": 250000, "eta": "0s"}
[09-02|16:25:21.483] INFO vm-executor c/vm_reexecute_test.go:401 finished executing sequence
[09-02|16:25:21.485] INFO c-chain-reexecution c/vm_reexecute_test.go:194 shutting down VM
[09-02|16:25:21.485] INFO <2q9e4r6Mu3U68nU1fYjgbR6JvwrRx36CohpAX5UQxse55x1Q5 Chain> core/txpool/legacypool/legacypool.go:449 Transaction pool stopped
[09-02|16:25:21.485] INFO <2q9e4r6Mu3U68nU1fYjgbR6JvwrRx36CohpAX5UQxse55x1Q5 Chain> core/blockchain.go:966 Closing quit channel
[09-02|16:25:21.485] INFO <2q9e4r6Mu3U68nU1fYjgbR6JvwrRx36CohpAX5UQxse55x1Q5 Chain> core/blockchain.go:969 Stopping Acceptor
[09-02|16:25:21.485] INFO <2q9e4r6Mu3U68nU1fYjgbR6JvwrRx36CohpAX5UQxse55x1Q5 Chain> core/blockchain.go:972 Acceptor queue drained                   t="4.359µs"
[09-02|16:25:21.485] INFO <2q9e4r6Mu3U68nU1fYjgbR6JvwrRx36CohpAX5UQxse55x1Q5 Chain> core/blockchain.go:975 Shutting down sender cacher
[09-02|16:25:21.485] INFO <2q9e4r6Mu3U68nU1fYjgbR6JvwrRx36CohpAX5UQxse55x1Q5 Chain> core/blockchain.go:979 Closing scope
[09-02|16:25:21.485] INFO <2q9e4r6Mu3U68nU1fYjgbR6JvwrRx36CohpAX5UQxse55x1Q5 Chain> core/blockchain.go:983 Waiting for background processes to complete
[09-02|16:25:21.485] INFO <2q9e4r6Mu3U68nU1fYjgbR6JvwrRx36CohpAX5UQxse55x1Q5 Chain> core/blockchain.go:1002 Shutting down state manager
[09-02|16:25:21.485] INFO <2q9e4r6Mu3U68nU1fYjgbR6JvwrRx36CohpAX5UQxse55x1Q5 Chain> core/blockchain.go:1007 State manager shut down                  t=198ns
[09-02|16:25:21.485] INFO <2q9e4r6Mu3U68nU1fYjgbR6JvwrRx36CohpAX5UQxse55x1Q5 Chain> core/blockchain.go:1012 Blockchain stopped
[09-02|16:25:21.485] INFO <2q9e4r6Mu3U68nU1fYjgbR6JvwrRx36CohpAX5UQxse55x1Q5 Chain> eth/backend.go:404 Stopped shutdownTracker
[09-02|16:25:21.485] INFO <2q9e4r6Mu3U68nU1fYjgbR6JvwrRx36CohpAX5UQxse55x1Q5 Chain> eth/backend.go:407 Closed chaindb
[09-02|16:25:21.485] INFO <2q9e4r6Mu3U68nU1fYjgbR6JvwrRx36CohpAX5UQxse55x1Q5 Chain> eth/backend.go:409 Stopped EventMux
[09-02|16:25:21.485] INFO c-chain-reexecution c/vm_reexecute_test.go:181 shutting down DB
BenchmarkReexecuteRange/[101,250000]-Config-archive-6         	       1	        85.29 mgas/s
PASS
ok  	github.com/ava-labs/avalanchego/tests/reexecute/c	313.560s
```

## How to Create and Use a Re-Execution Snapshot

Let's walk through how to create a state snapshot for re-execution from scratch and how to use it. To do so, we'll walk through:

- Importing the required block range
- Executing the initial range [1, N]
- Exporting the state snapshot to S3
- Re-executing from where we left off on the current state
- Re-executing by importing the current state from S3

### Generate Initial State Snapshot

To generate our initial state snapshot locally, we will:

- Import the block range including at least blocks in [1, N]
- Execute the block range [1, N]

First, we will import the first 10k blocks. To see what block databases are available, you can check the contents of the S3 bucket with:

```bash
s5cmd ls s3://avalanchego-bootstrap-testing | grep blocks
```

In this case, we will use the directory: `s3://avalanchego-bootstrap-testing/cchain-mainnet-blocks-10k-ldb/`. To import it:

```bash
export EXECUTION_DATA_DIR=$HOME/.reexecute-cchain/walkthrough
./scripts/copy_dir.sh "s3://avalanchego-bootstrap-testing/cchain-mainnet-blocks-10k-ldb/**" "$EXECUTION_DATA_DIR/blocks"
```

Next, we need to want to execute the range of blocks [1, N]. We use 1 as the initial start block, since VM initialization vacuously executes the genesis block.

We can execute an arbitrary range [N, N+K] provided we have the required inputs:

- `CURRENT_STATE_DIR` - the directory with the current state as of last accepted block N-1
- `BLOCK_DIR` - the directory containing a LevelDB instance with the required block range [N, N+K]
- `START_BLOCK` - the first block to execute in the range (inclusive)
- `END_BLOCK` - the last block to execute in the range (inclusive)

To generate this from scratch, we can use a directory path for `CURRENT_STATE_DIR` that is initially empty:

```bash
export CURRENT_STATE_DIR=$EXECUTION_DATA_DIR/current-state
export BLOCK_DIR=$EXECUTION_DATA_DIR/blocks
START_BLOCK=1 END_BLOCK=100 ./scripts/benchmark_cchain_range.sh
```

This initializes the contents of `$EXECUTION_DATA_DIR/current-state` to include two subdirectories:

- `chain-data-dir`
- `db`

The `chain-data-dir` is the path passed in via `*snow.Context` to the VM as `snowContext.ChainDataDir`. If the VM does not populate it, it may remain empty after a run.

The `db` directory is used to initialize the leveldb instance used to create two nested PrefixDBs: the database passed into `vm.Initialize(...)` and the database used by shared memory.
These two databases must be built on top of the same base database as documented in the shared memory [README](../../../chains/atomic/README.md#shared-database).

The expected directory structure will look something like:

```
$HOME/exec-data
├── blocks
│   ├── 000001.log
│   ├── CURRENT
│   ├── LOCK
│   ├── LOG
│   └── MANIFEST-000000
└── current-state
    ├── chain-data-dir
    └── db
        ├── 000002.ldb
        ├── 000003.log
        ├── CURRENT
        ├── CURRENT.bak
        ├── LOCK
        ├── LOG
        └── MANIFEST-000004
```

### Export Current State to S3

After generating the `$EXECUTION_DATA_DIR/current-state` directory from executing the first segment of blocks, we can take a snapshot of the current state and push to S3 (or copy to another location including a local directory if preferred) for re-use.

Since we are already using the S3 bucket `s3://avalanchego-bootstrap-testing`, we'll re-use it here. We'll use the `copy-dir.sh` script, which takes in two parameters:

-- local path to recursive copy contents from
-- S3 bucket destination path

To avoid clobbering useful data, `export-dir-to-s3` will first attempt to check that the destination does not yet exist and that the path does not have any nesting. For example, `s3://avalanchego-bootstrap-testing/target-dir/` is valid, but `s3://avalanchego-bootstrap-testing/nested/target-dir/` is invalid because it contains two levels of nesting.

As a result, if you run into a warning using this command, check the current contents using either the AWS Console or `s5cmd ls` and pick a valid, unused prefix.

```bash
./scripts/copy_dir.sh "$EXECUTION_DATA_DIR/current-state/" "s3://avalanchego-bootstrap-testing/cchain-current-state-test/"
```

### Re-Execute C-Chain Range

Now that we've pushed the current-state back to S3, we can run the target range of blocks [101, 200] either re-using the data we already have locally or copying the data in fresh using the `benchmark_cchain_range.sh` script.

First, let's continue executing using the already available `CURRENT_STATE_DIR` and `BLOCK_DIR`. Since we have already exported these values, the script will pick them up and we can set only the `START_BLOCK` and `END_BLOCK` parameters:

```bash
START_BLOCK=101 END_BLOCK=200 ./scripts/benchmark_cchain_range.sh
```

Note: if you attempt to re-execute a second time on the same data set, it will fail because the current state has been updated to block 200.

### Re-Execute C-Chain Range with Copied Data

Next, we can re-execute the same range using the `CURRENT_STATE_DIR` that we exported to S3.

This time we will copy the same block directory from S3 and copy the state snapshot that we just exported into S3 to pick up re-execution from where we left off.

Specify the following parameters:

- `EXECUTION_DATA_DIR` - local path to copy the block and current state directories
- `BLOCK_DIR_SRC` - source path to copy the blocks from (supports both local directory and S3 URI)
- `CURRENT_STATE_DIR_SRC` - source path to copy the current state directory from (supports both local directory and S3 URI)
- `START_BLOCK` - first block to execute (inclusive)
- `END_BLOCK` - final block to execute (inclusive)

We'll use a new `EXECUTION_DATA_DIR` for this run to avoid conflicts with previous runs from this walkthrough:

```bash
BLOCK_DIR_SRC=cchain-mainnet-blocks-10k-ldb CURRENT_STATE_DIR_SRC=cchain-current-state-test START_BLOCK=101 END_BLOCK=10000 EXECUTION_DATA_DIR=$HOME/.reexecute-cchain/reexecute-with-copied-data ./scripts/benchmark_cchain_range.sh
```

## Predefined Configs

To support testing the VM in multiple configurations, the benchmark supports a set of pre-defined configs passed via the `CONFIG` environment variable.

The currently supported options are: "default", "archive", and "firewood".

To execute a benchmark with any of these options, you must use a compatible `CURRENT_STATE_DIR` or `CURRENT_STATE_DIR_SRC` or the VM will refuse to start with an incompatible existing database and newly provided config.

The `CONFIG` parameter currently only supports pre-defined configs and not passing a full JSON blob in, so that we can define corresponding names for each config option. The config name is attached as a label to the exported metrics and included in the name of the sub-benchmark (used by GitHub Action Benchmark to separate historical results with different configs).

## Testing with Custom Dependency Versions

The benchmarks support testing with custom versions of `libevm` and `firewood` dependencies. This is useful for:
- Testing unreleased versions before merging
- Benchmarking performance changes in dependencies
- Reproducing issues with specific dependency versions

### Local Usage

**Prerequisite**: You must be in a nix shell (`nix develop`).

Use `run_polyrepo.sh` to set up custom dependencies via environment variables:
- `LIBEVM_REF` - Git ref for libevm (runs `go get` and `go mod tidy`)
- `FIREWOOD_REF` - Git ref for firewood (runs `polyrepo sync firewood@FIREWOOD_REF`)

```bash
# Both libevm and firewood
LIBEVM_REF=v1.2.3 FIREWOOD_REF=abc123def ./scripts/run_polyrepo.sh

# Only firewood
FIREWOOD_REF=abc123def ./scripts/run_polyrepo.sh

# Only libevm
LIBEVM_REF=v1.2.3 ./scripts/run_polyrepo.sh

# Then run the benchmark
./scripts/run_task.sh test-cchain-reexecution -- firewood-101-250k
```

### CI Usage

Use `with-dependencies` to specify custom versions. Either or both can be provided:

```bash
gh workflow run "C-Chain Re-Execution Benchmark GH Native" \
  -f test=firewood-101-250k \
  -f with-dependencies="firewood=abc123,libevm=v1.2.3" \
  -f runner=blacksmith-4vcpu-ubuntu-2404
```

See [Trigger Workflow Dispatch with GitHub CLI](#trigger-workflow-dispatch-with-github-cli) for more examples.

## Metrics

The C-Chain benchmarks export VM metrics to the same Grafana instance as AvalancheGo CI: https://grafana-poc.avax-dev.network/.

To export metrics for a local run, set the environment variables `METRICS_COLLECTOR_ENABLED=true`:

```bash
export METRICS_COLLECTOR_ENABLED=true
./scripts/benchmark_cchain_range.sh hashdb-101-250k
```

You can view granular C-Chain processing metrics with the label attached to this job (job="c-chain-reexecution") [here](https://grafana-poc.avax-dev.network/d/Gl1I20mnk/c-chain?orgId=1&from=now-5m&to=now&timezone=browser&var-datasource=P1809F7CD0C75ACF3&var-filter=job%7C%3D%7Cc-chain-reexecution&var-chain=C&refresh=10s).

**NOTE: Prometheus credentials are required for collection**

---

To attach additional labels to the metrics from a local run, set the `LABELS` environment variable to a comma separated list of key value pairs:

```bash
export LABELS=user=alice,os=ubuntu
```

Note: to ensure Prometheus gets a final scrape at the end of a run, the test will sleep for 2s greater than the 10s Prometheus scrape interval, which will cause short-running tests to appear to take much longer than expected. Additionally, the linked dashboard displays most metrics using a 1min rate, which means that very short running tests will not produce a very useful visualization.

For a realistic view, run the default C-Chain benchmark in the [Quick Start](#quick-start) or view the preview URL printed by the [c-chain-benchmark](../../../.github/workflows/c-chain-reexecution-benchmark-gh-native.yml) job, which executes the block range [101, 250k].

### Per-Instruction Latency

Passing `--op-latency-output-file=<path>` to the benchmark times every EVM instruction and, when the run ends, writes the mean and standard deviation of the latency of each (opcode, gas) pair to `<path>` as CSV, followed by the same for calls and creations that could not pay for themselves, creations that found their address taken, precompile calls, code deposits, the time transactions spent outside the interpreter loop and the time the prebuilt-schedule parallel executor's tasks spent outside the transactions they applied (see [below](#calls-out-of-gas)):

```
op,gas,count,mean_ns,stddev_ns,cv,mean_ns_per_gas,log2_deviation
```

- `gas` is the constant plus dynamic gas charged for the instruction, excluding gas forwarded to a callee and the 2300 gas stipend that a call transferring value adds to it, which the callee uses or gives back.
- Gas is counted as charged, before any refund, on every kind of row. Before Apricot Phase 1, a transaction is refunded part of the gas it used, as counted by its `SSTORE` and `SELFDESTRUCT` instructions and up to half of it, which no row accounts for.
- Latency covers the whole instruction, including its gas calculation. It excludes the time spent in nested call frames, whose instructions are reported in turn, and in precompile calls and code deposits, which are reported on rows of their own.
- The first `JUMP` or `JUMPI` that runs a contract's code in a transaction also analyses the code for jump destinations, and that is timed in it. From Durango on, init code pays for the analysis with its word gas (EIP-3860).
- Instructions that fail before executing, because the stack is too short or too deep or because they run out of gas, are not reported, except for calls and creations that run out of gas ([below](#calls-out-of-gas)).
- `stddev_ns` is the sample standard deviation: the square root of the unbiased sample variance.
- `cv` is the coefficient of variation, `stddev_ns` divided by `mean_ns`: how much executions of the same opcode at the same gas differ in time. At `1`, an execution one standard deviation slower than the mean takes twice as long as the mean. It is empty where `mean_ns` is zero.
- `mean_ns_per_gas` is `mean_ns` divided by `gas`. It is empty for instructions that charge no gas, such as `STOP`.
- `log2_deviation` is the base-2 logarithm of `mean_ns_per_gas` divided by that of the baseline row, so over- and under-pricing by the same factor are equally far from 0. `0` means the same latency per gas as the baseline, `+1` means taking twice as long per unit of gas, and `-1` means being charged twice as much per unit of time. It is empty where `mean_ns_per_gas` is empty or zero.
- The baseline is the typical instruction: ordering every executed instruction that charged gas by its latency per gas, it is the (opcode, gas) pair of the one in the middle. It is logged at the end of the run as `baseline-op`, `baseline-gas` and `baseline-ns-per-gas`, and is the row whose `log2_deviation` is `0`.
- Every recorded latency includes the cost of about one clock read of measurement overhead, plus one more for each interval cut out of it: a nested call frame, a precompile run or a code deposit. libevm counts the reads that each row's samples include. The cost of a clock read is measured at the end of the run, averaged over a few measurements, and subtracted from `mean_ns` once per read before the file is written, so `mean_ns` and `mean_ns_per_gas` are net of them. The cost of one read is logged as `clock-read-ns`.

The end of the run also logs three summaries of how well gas tracks latency:

- `time-gas-share-distance`: the fraction of all gas that would have to be moved between instructions for gas to be proportional to time. `0` means gas tracks time exactly.
- `log-log-slope` and `log-log-r2`: the fit of log(latency) against log(gas), weighted by execution count. A slope of `1` means latency is proportional to gas; below `1` means expensive instructions are charged more per unit of time than cheap ones.
- `spearman`: the rank correlation between gas and mean latency across rows. `1` means charging more gas always means taking longer, regardless of by how much.

The summaries above compare the mean latency of each row with its gas. Two more also account for the spread within a row, where the gas charged was identical but the time taken was not:

- `per-instruction-pearson`: the correlation between gas and latency over every executed instruction, rather than over the rows.
- `within-row-variance-share`: the fraction of the variance of instruction latency that is found among executions of the same opcode at the same gas. No pricing of the existing rows can account for this part.

#### Calls Out of Gas

A `CALL`, `CALLCODE`, `DELEGATECALL`, `STATICCALL`, `CREATE` or `CREATE2` that cannot pay for itself fails before calling or creating anything, and the call frame it is in fails with it, burning all the gas that the frame had left. Such instructions are reported on rows of their own, right after the instruction rows:

- `op` is the opcode followed by `_OOG`, such as `CALL_OOG`.
- `gas` is all the gas that the frame had left when the instruction began, which it burned. An instruction that would need more gas than can be counted, because of the memory it would use, counts as running out, and so does a `CREATE` or `CREATE2` whose init code is too large.
- The time is that of finding out, and includes one clock read.

A `CREATE` or `CREATE2` whose new contract's address already has a nonce or code creates nothing, and burns all the gas it was to give the contract: all but a 64th of what its frame had left once it had paid for itself. The frame carries on. Such creations come next, on rows of their own:

- `op` is the opcode followed by `_COLLISION`, such as `CREATE2_COLLISION`.
- `gas` is the gas charged for the instruction plus the gas it burned.
- The time is that of the whole instruction, as for the instruction rows.

If there were any, the end of the run logs `calls out of gas versus the gas they burned` and `creations finding their address taken versus the gas they cost`, with the same fields as the transaction summaries [below](#time-outside-the-interpreter-loop), except that the gas is `mean-gas`.

Gas burned in any other way is reported nowhere:

- A call frame that fails with an error other than a revert burns all the gas it was given, less what its reported rows account for. Such errors include running out of gas at an instruction other than those above, `INVALID` and undefined opcodes, invalid jumps, stack errors, writing in a read-only context (as a `CALL` transferring value does), and reading return data out of range.
- So does a creation that fails after its init code has run: because the code it returns is too large or starts with `0xEF`, or because it cannot pay for the code's deposit.
- A precompile that fails with an error other than running out of gas or a revert burns the rest of the gas supplied to it. A revert is exactly `ErrExecutionReverted`: an error that wraps it burns the gas too.
- A transaction whose own contract creation finds its address taken burns all the gas it has left after its intrinsic gas.

#### Precompile Runs and Code Deposits

Running a precompile and storing the code of a created contract are paid for by gas of their own: the precompile's gas, and 200 gas per byte of code. That is so whether a `CALL`- or `CREATE`-family instruction does them or the transaction itself does, by calling a precompile or creating a contract. They are reported on rows of their own, after the instruction rows, and their time is excluded from the instruction or transaction that did them. So are calls to a precompile that run out of gas, which burn all the gas supplied to it, whether the precompile could not pay for itself, ran out while running, or passed on the out-of-gas error of a call it made back into the EVM:

- `op` is `PRECOMPILE_<address>` for the runs of a precompile, such as `PRECOMPILE_0x0000000000000000000000000000000000000001` for `ecrecover`, `PRECOMPILE_OOG_<address>` for the calls to it that ran out of gas, and `CODE_DEPOSIT` for code deposits.
- `gas` is the gas the precompile consumed, all the gas supplied to a call that ran out of gas, or the gas charged for the deposit. When a precompile reverts, the rest of the gas supplied to it goes back to the caller. When it fails with any other error but running out of gas, the rest is burned and not reported ([above](#calls-out-of-gas)).
- A stateful precompile can call back into the EVM. The call frames that it runs are reported per instruction, and the precompiles that it calls on rows of their own, so neither their time nor their gas is the calling precompile's. Making each call, such as taking a snapshot and loading the callee's code, stays in the calling precompile's time, as it does in a `CALL` instruction's.
- Clock reads are subtracted as for instructions.
- `log2_deviation` is measured against the same baseline as the instruction rows. These rows are not part of the baseline or of any of the summaries above.

If there were any, the end of the run logs `precompile runs versus their gas`, `precompile calls out of gas versus the gas they burned` and `code deposits versus their gas`, with the same fields as the transaction summaries [below](#time-outside-the-interpreter-loop), except that the gas is `mean-gas`. For precompiles, `within-row-variance-share` is the fraction of the variance of the time that is found among runs of the same precompile at the same gas: different precompiles charging the same gas are priced by different rules.

#### Time Outside the Interpreter Loop

Applying a transaction takes more than its instructions: it also checks the sender's nonce and balance, buys gas, prepares the access list, loads the recipient and its code, transfers value, refunds gas and pays the fee, and a plain value transfer runs no instructions at all. That work is paid for by the transaction's intrinsic gas: the base cost plus the calldata, access list and contract creation costs. The rows at the end of the file describe it, one per kind of transaction and intrinsic gas:

- `op` is `TX_NO_CODE` for transactions that ran no code, such as plain value transfers, and `TX_CODE` for those that called an account with code or created a contract with init code. Calling a precompile runs no code, unless the precompile calls back into an account with code.
- `gas` is the intrinsic gas, less the gas for verifying any predicates in the access list, such as Warp messages. That gas is charged as intrinsic gas, but the predicates are verified with the block, outside `ApplyMessage` (and not at all when re-executing). Parsing them to price them, and adding them to the access list, are done in `ApplyMessage` and timed with the transaction. The end of the run logs how many transactions had predicates and their gas in all, as `intrinsic gas for work outside the transactions, left out of their rows`. A call without calldata or an access list is charged 21000.
- The time is that of applying the message (`ApplyMessage`) less that of the interpreter loop, which the instruction rows already cover, and less that of running a precompile that the transaction calls directly or storing the code of a contract that it creates, which the [rows above](#precompile-runs-and-code-deposits) cover. Work that the block executor does for a transaction around `ApplyMessage`, such as recovering its sender from its signature (which the 21000 base cost pays for) or building its receipt, is not included (with `parallel-deterministic-prebuilt-delta`, it is in the [task rows](#parallel-executor-tasks) instead), and neither are messages that fail a consensus check and so are not applied. A parallel executor that executes a transaction more than once records it every time, as it does its instructions; the sequential executor records each transaction once.
- Clock reads are subtracted as for instructions: one, plus one for each interpreter frame, precompile call or code deposit cut out of the time.
- `log2_deviation` is measured against the same baseline as the instruction rows. These rows are not part of the baseline or of any of the summaries above.

The end of the run logs `time outside the interpreter loop versus intrinsic gas` three times: for all transactions (`txs=all`), for those `without code` and for those `with code`. Here, as on the rows, the intrinsic gas is less any for verifying predicates:

- `count`, `mean-ns` and `mean-intrinsic-gas`: the number of transactions, the average time they spent outside the loop and the average intrinsic gas they were charged.
- `ns-per-gas` and `log2-deviation`: the total time divided by the total intrinsic gas, and how far that is from the baseline, as for `log2_deviation`.
- `cv`: the standard deviation of the time over every transaction, relative to `mean-ns`.
- `within-row-variance-share`: the fraction of the variance of the time that is found among transactions charged the same intrinsic gas, which intrinsic gas cannot account for however it is priced.
- `time-share` and `gas-share`: the group's share of all the recorded time and gas, that of every kind of row included.

#### Parallel Executor Tasks

With `parallel-deterministic-prebuilt-delta`, every transaction is applied in an execute task, and its execution validated and committed in a validate task. Each task does work besides applying the transaction. The last rows of the file describe that work, one per kind of task, against a nominal price of 1 gas per task:

- `op` is `EXECUTE_TASK` or `VALIDATE_TASK`, and `gas` is `1`. Only the validate task charges that gas to the worker's gas clock, as committing the transaction ends, matching the 1 gas that the packer gives every validate task. An execute task charges none of its own: the packer only starts its validate task at least 1 gas after it ends, which some packing policies leave as a 1-gas gap (`conflict_aware`, which also leaves one after every validate task) and others fill (the `cw_*` policies). Any gap between tasks is fast-forwarded before the next task starts, outside both. This assumes `vm.AlignSchedulerGasWithExecutionTime` is false, as it is unless a test sets it; otherwise the tasks are also charged for the state they validate and commit.
- An execute task's time is that of preparing the transaction's state and execution context, such as resetting the transaction's state and the EVM; at the transaction's first execution, of converting it to a message, which recovers its sender from its signature unless the block's background sender recovery got there first; and of publishing the result to the other workers. Like the rest of both tasks' work, it is paid for by the transaction's 21000 base cost, but it can make the row bimodal.
- A validate task's time is that of checking what the transaction read; of executing it again if it read stale state; of committing what it wrote, including building its receipt and the `+1` gas bump; of releasing the transaction's state; and of publishing the commit. A re-execution charges the transaction's gas to the worker's clock a second time, which makes the worker miss its next scheduled task and fails the run, unless it was the worker's last task; so re-executions are rare in these rows.
- A task's time does not include `ApplyMessage`, which the transaction and instruction rows cover, or the executor's own timing of the task's parts and the bookkeeping that goes with it.
- Waiting for the schedule to let a task start, such as for the worker to have the least gas or for a predecessor to finish, is not part of either task. It is reported in the `chain/workers/spin-wait` metric (`worker_spin_wait_time_ns`) instead.
- Clock reads are subtracted as for instructions: one, plus one for each transaction applied and each piece of the executor's own timing left out of the time.
- `log2_deviation` is measured against the same baseline as the instruction rows. At a nominal 1 gas it is far from 0, and means little more than the time itself. These rows are not part of the baseline or of any of the instruction summaries.

The end of the run logs `parallel executor tasks outside the transactions they apply versus their gas` once, for both kinds of task together, with the same fields as the transaction summaries above, except that the gas is `mean-gas`. Other executors record no task rows.

Timing every instruction slows execution down several-fold, so throughput results from a run with this flag set are not comparable to those from a run without it.

## CI

Benchmarks are run via [c-chain-benchmark-gh-native](../../../.github/workflows/c-chain-reexecution-benchmark-gh-native.yml) and [c-chain-reexecution-benchmark-container](../../../.github/workflows/c-chain-reexecution-benchmark-container.yml).

To run on our GitHub [Actions Runner Controller](https://github.com/actions/actions-runner-controller) installation, we need to specify a container and add an extra installation step. Unfortunately, once the YAML has been updated to include this field at all, there is no way to populate it dynamically to skip the extra layer of containerization. To support both ARC and GH Native jobs (including Blacksmith runners) without this unnecessary layer, we separate this into two separate workflows with their own triggers.

The runner options are:
- native GH runner options (ex. `ubuntu-latest`, more information [here](https://docs.github.com/en/actions/concepts/runners/github-hosted-runners))
- Actions Runner Controller labels (ex. `avalanche-avalanchego-runner-2tier`)
- Blacksmith labels (ex. `blacksmith-4vcpu-ubuntu-2404`, more information [here](https://docs.blacksmith.sh/blacksmith-runners/overview#runner-tags))

Both workflows provide three triggers:

- `manual_workflow`
- `pull_request`
- `schedule`

The manual workflow takes in all parameters specified by the user. To more easily specify a CI matrix and avoid GitHub's pain inducing matrix syntax, we define simple JSON files with the exact set of configs to run for each `pull_request` and `schedule` trigger. To add a new job for either of these triggers, simply define the entry in JSON and add it to run on the desired workflow.

The workflows support two approaches:
1. **Test-based**: Specify a predefined `test` name (e.g., `"test": "firewood-101-250k"`)
2. **Custom parameters**: Leave `test` empty and provide `config`, `start-block`, `end-block`, `block-dir-src`, `current-state-dir-src`

For example, to add a Firewood benchmark to execute the block range [101, 250K] on a daily basis, add the following entry under the `schedule` include array in the [GH Native JSON file](../../../.github/workflows/c-chain-reexecution-benchmark-gh-native.json).

```json
{
    "runner": "blacksmith-4vcpu-ubuntu-2404",
    "test": "firewood-101-250k",
    "timeout-minutes": 30
}
```

## Trigger Workflow Dispatch with GitHub CLI

To trigger runs conveniently, you can use the [GitHub CLI](https://cli.github.com/manual/gh_workflow_run) to trigger workflows.

### Using a Predefined Test

```bash
gh workflow run "C-Chain Re-Execution Benchmark GH Native" \
  -f test=firewood-101-250k \
  -f runner=blacksmith-4vcpu-ubuntu-2404 \
  -f timeout-minutes=60
```

### Using Custom Dependency Versions

Use `with-dependencies` to specify `firewood=<ref>` and/or `libevm=<ref>`:

```bash
gh workflow run "C-Chain Re-Execution Benchmark GH Native" \
  -f test=firewood-101-250k \
  -f with-dependencies="firewood=abc123def,libevm=v1.2.3" \
  -f runner=blacksmith-4vcpu-ubuntu-2404 \
  -f timeout-minutes=60
```

### Using Custom Parameters

```bash
gh workflow run "C-Chain Re-Execution Benchmark GH Native" \
  -f block-dir-src=cchain-mainnet-blocks-1m-ldb \
  -f current-state-dir-src=cchain-current-state-hashdb-full-100 \
  -f start-block=101 \
  -f end-block=250000 \
  -f config=default \
  -f runner=ubuntu-latest \
  -f timeout-minutes=360
```

### Pushing Post-Execution State to S3

```bash
gh workflow run "C-Chain Re-Execution Benchmark GH Native" \
  -f test=hashdb-101-250k \
  -f runner=blacksmith-4vcpu-ubuntu-2404 \
  -f push-post-state=s3://avalanchego-bootstrap-testing/cchain-current-state-new/ \
  -f timeout-minutes=60
```
