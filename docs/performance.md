# Receipt workflow performance

This page covers the standalone performance pass at commit `f134969`. The Standard release also measures the current engine with one and three voters. [Replication benchmark](cluster-performance.md)

On this single-host workload, grouping SQLite commits increased Weeny throughput from 21.89 to 45.23 immediate receipts per second and lowered observed completion p99 from 853 to 431 ms. With a one-second durable timer, throughput rose from 11.54 to 13.63/s and p99 fell from 1,824 to 1,379 ms. DBOS had the highest median throughput in both workloads. Optimized Weeny had the lowest observed completion p99 in both. [Raw samples](performance-samples.jsonl)

## Measured results

Each rate is the median of three trials, with the full trial range in parentheses. Latencies are nearest-rank percentiles pooled across all three trials, rounded to the nearest millisecond. Each row at concurrency 16 has 384 measured executions. Start latency ends when the engine's start API returns. Completion latency starts at the same instant and ends when the client observes terminal success. The timer, dispatches and status polling are included.

**Immediate receipts, 16 concurrent clients**

| Engine | Completed/s (range) | Start p50 / p95 / p99, ms | Completion p50 / p95 / p99, ms |
| --- | ---: | ---: | ---: |
| Weeny baseline | 21.89 (21.53–22.57) | 35 / 70 / 99 | 713 / 806 / 853 |
| Weeny optimized | 45.23 (45.13–45.92) | 25 / 58 / 82 | 350 / 409 / 431 |
| Conductor OSS | 22.31 (16.81–46.08) | 37 / 320 / 479 | 330 / 1,003 / 1,473 |
| DBOS | 50.79 (47.47–51.09) | 13 / 571 / 1,116 | 141 / 1,112 / 1,772 |
| Temporal | 35.14 (33.29–35.22) | 31 / 57 / 76 | 445 / 596 / 711 |

**One-second durable timer followed by the same receipt, 16 concurrent clients**

| Engine | Completed/s (range) | Start p50 / p95 / p99, ms | Completion p50 / p95 / p99, ms |
| --- | ---: | ---: | ---: |
| Weeny baseline | 11.54 (10.66–11.69) | 25 / 57 / 87 | 1,321 / 1,748 / 1,824 |
| Weeny optimized | 13.63 (13.56–13.70) | 16 / 55 / 80 | 1,102 / 1,335 / 1,379 |
| Conductor OSS | 11.78 (11.73–12.10) | 8 / 163 / 259 | 1,227 / 1,534 / 1,936 |
| DBOS | 13.91 (13.85–13.99) | 5 / 95 / 208 | 1,075 / 1,310 / 1,426 |
| Temporal | 11.76 (11.64–11.95) | 5 / 40 / 74 | 1,297 / 1,488 / 1,559 |

**Immediate receipts, one client**

Each row has 192 measured executions. This checks the cost of running a single order when no other execution is ready to share a transaction.

| Engine | Completed/s (range) | Start p50 / p95 / p99, ms | Completion p50 / p95 / p99, ms |
| --- | ---: | ---: | ---: |
| Weeny baseline | 18.96 (18.78–19.16) | 9 / 12 / 16 | 51 / 67 / 76 |
| Weeny optimized | 25.65 (25.64–25.67) | 7 / 11 / 13 | 39 / 44 / 49 |

Conductor's immediate throughput varied substantially across the three trials. DBOS completed half of immediate receipts within 141 ms and had a 1,772 ms p99. Temporal's start p99 was 76 ms for immediate receipts and 74 ms with the timer. Three small trials give limited precision for any tail estimate.

## What ran

Measured on 30 November 2026 on an Apple M3 Max, 14 CPU cores and 36 GiB RAM, macOS 15.7.4, with local APFS storage. All engines ran natively on ARM64. Services communicated over loopback. The Python load generator, engine, workers, Queue and EventBridge shared the host. The Weeny services used Rust 1.100.1 release builds. The client used Python 3.12.12 and boto3/botocore 1.40.72. Timed trials ran one engine at a time, without CPU pinning. [Reference service revisions](../tests/reference-revisions.txt)

Each engine received an approved order with a 1,024-byte customer note, branched on approval, optionally waited one second using its durable timer, sent a receipt through SQS and published its order and returned SQS message ID through EventBridge. Immediate workflows omit the timer entirely. A real EventBridge rule forwarded the outcome to a separate observation queue. After each timed batch the harness read both queues, matched order, execution ID and SQS message ID, and checked for additional visible messages. Across both client counts, 4,224 executions were timed and 4,710 receipt/outcome pairs were verified including warmups. The Scheduler ran idle during measurement. A separate scheduled receipt passed end to end. [Benchmark harness](../bench/receipt.py) · [Weeny workflow](../examples/receipt.asl.json)

Each repetition started fresh engine and destination stores. For each timer condition, 16 warmup completions preceded 128 measured completions at concurrency 16. The one-client check used one warmup and 64 measured completions per repetition. Each client checked status immediately after start and slept 20 ms after each nonterminal response. The throughput denominator runs from submission of the timed batch to its last observed success. Queue draining, service startup and warmup are outside that interval. Timer condition order alternated by repetition, and peer trial order rotated.

| Engine | Version and setup |
| --- | --- |
| Weeny | Baseline commit `f061729` and the dispatcher in this revision. Signed HTTP Step Functions API, built-in Rust integrations, up to four external calls at once, bundled SQLite 3.50.2, WAL, synchronous FULL and fullfsync. |
| Conductor OSS | 3.34.5, native Temurin 25.0.5.1+2 JVM with a 256 MiB initial and 1 GiB maximum heap. Published server JAR, SQLite database, queue and indexing, JDBC WAL URL. REST client, SWITCH/WAIT and two SIMPLE tasks with two batch pollers and a 16-thread Python worker pool. [Release](https://github.com/conductor-oss/conductor/releases/tag/v3.34.5) · [Adapter](../bench/peer_conductor.py) |
| DBOS | DBOS SDK 3.7.0 in the Python load-generator process, file-backed SQLite, SQLAlchemy 2.1.9, 32 executor threads, DBOS workflow and two decorated steps. Start and status are local library calls. [Release](https://pypi.org/project/dbos/3.7.0/) · [Adapter](../bench/peer_dbos.py) |
| Temporal | CLI 1.10.1 with Server 1.32.2 in headless development mode and file-backed SQLite. Python SDK 1.37.0 over gRPC, one workflow worker, two activities and a 16-thread activity pool. [Release](https://github.com/temporalio/cli/releases/tag/v1.10.1) · [Adapter](../bench/peer_temporal.py) |

The comparison measures the complete path each runtime offers for this workload. Protocols, task implementations, history payloads, thread counts and persistence settings differ. Power-loss guarantees were not calibrated across engines. The one-second timer itself caps a 16-client closed loop at 16 completions/s before execution overhead. These rates describe a local, short, success-path workload with warm processes. Distributed deployments, saturated open-loop traffic, sustained database growth and failure-path throughput would need separate measurements.

## What changed in Weeny

An instrumented baseline ran 80 immediate receipts, including 16 warmups, at concurrency 16. It recorded 80 start commits, 320 engine claim/transition commits and 160 completion commits. Across those writes, 3.300 seconds of the 3.389 seconds holding the database lock were inside SQLite commit. Elapsed time was measured around lock acquisition, transaction work and commit with a monotonic clock.

The dispatcher now selects the oldest due runs, applies available task results and commits the next dispatch markers together. It advances at most eight local transitions per selected run and selects at most four runs per transaction. It dispatches available work immediately, with up to four external calls in flight. A separate instrumented run of the same 80 receipts used 80 start commits and 133 engine write commits, down from 560 total to 213. Measured commit time summed to 1.446 seconds. Profiling binaries were excluded from the throughput results. [Dispatcher](../src/engine.rs)

Start acknowledgments still follow a durable start commit. Every external call follows a committed attempt and history entry. A late result must match the active attempt, and a restart with an unresolved dispatch exposes `Weeny.AmbiguousTask`. The SDK tests include a destination reading committed SQLite history at request receipt and a looping state machine running alongside a second execution and a stop request. The native run passed all 14 SDK and recovery cases, three Rust tests, Clippy with warnings denied, the 25-call AWS fixture replay and the four-service scheduled receipt. The optimized Linux ARM64 binary also passed the Rust tests and the 25-call signed fixture replay. [Recovery tests](../tests/test_workflow.py) · [Compatibility evidence](verification.md)

## Reproduce

Build the pinned Weeny Queue, EventBridge and Scheduler releases listed in the reference revisions file. The existing Linux workflow includes the exact build loop. Install the benchmark requirements in a Python 3.12 virtual environment. Set the variables below to absolute paths. For Conductor, the tested ARM64 server JAR is at `/app/libs/conductor-server.jar` in the official multi-platform image `conductoross/conductor@sha256:288e32f3bf66211725cb4df8b0fd8c16a2bd6a99ac497806ba02a9b727953ce9`. [Build loop](../.github/workflows/linux.yml) · [Python pins](../bench/requirements.txt)

```sh
cargo build --release --locked
python -m pip install -r bench/requirements.txt
export WORKFLOW_BIN="$PWD/target/release/weeny-step-functions"
export REF_BIN=/path/to/pinned/weeny/binaries
export CONDUCTOR_JAR=/path/to/conductor-server.jar
export CONDUCTOR_JAVA=/path/to/temurin/bin/java
export TEMPORAL_CLI=/path/to/temporal
for engine in weeny conductor dbos temporal; do
  python bench/receipt.py "$engine" --bin-dir "$REF_BIN" --output "$engine.jsonl"
done
python bench/receipt.py weeny --wait 0 --concurrency 1 --count 64 \
  --bin-dir "$REF_BIN" --output weeny-single.jsonl
```

To repeat the before/after check, build `f061729` in a separate checkout, point `WORKFLOW_BIN` at that release executable, and run the current harness with a fresh output filename. Use `--reps 1 --offset N` to interleave engines by repetition. Each raw row contains throughput, trial percentiles, verified-pair count and an array of per-execution `[start_ms, completion_ms]` samples. [Raw samples](performance-samples.jsonl)
