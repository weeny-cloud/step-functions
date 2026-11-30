# Standalone and three-voter receipt performance

On one M3 Max, the Standard release completed 44.95 immediate receipts/s in standalone mode and 20.77/s with three Raft voters. The one-second wait narrowed that gap to 13.55/s and 11.13/s. The three-voter mode acknowledges mutations after quorum and checks quorum for each API read. Both modes use durable SQLite WAL commits. [Raw samples](cluster-performance-samples.jsonl)

| Configuration | Timer | Completed/s, median (range) | Start p50 / p95 / p99, ms | Completion p50 / p95 / p99, ms |
| --- | --- | ---: | ---: | ---: |
| Standalone | None | 44.95 (42.98–45.68) | 26 / 65 / 83 | 356 / 413 / 450 |
| Three voters | None | 20.77 (20.53–21.44) | 74 / 141 / 167 | 754 / 879 / 949 |
| Standalone | 1 s | 13.55 (13.41–13.70) | 17 / 53 / 75 | 1,097 / 1,326 / 1,349 |
| Three voters | 1 s | 11.13 (11.02–11.26) | 52 / 138 / 165 | 1,324 / 1,752 / 1,900 |

Measured on 30 November 2026 with the Standard engine at `70ad87a`. All processes ran natively on one Apple M3 Max, macOS 15.7.4, with local APFS storage. Voters used independent state directories and loopback peer traffic, with the production default snapshot interval of 1,024 log entries. The experiment used fresh stores each repetition. Local disk and network contention were shared. Inter-host latency, physical disk faults and cluster saturation were outside the benchmark.

Each condition used 16 closed-loop clients, 16 warmups and 128 measured receipts per repetition, with three repetitions. Clients used a signed SDK start and polled for terminal success with 20 ms between nonterminal responses. Completion includes the optional wait, real SQS SendMessage and EventBridge PutEvents. The harness verified all 1,728 correlated receipt/outcome pairs including warmups. Throughput is the median of three batch rates and latencies are pooled nearest-rank percentiles. [Pinned Queue, EventBridge and Scheduler revisions](../tests/reference-revisions.txt)

```sh
export WORKFLOW_BIN="$PWD/target/release/weeny-step-functions"
for voters in 1 3; do
  python bench/receipt.py weeny --weeny-voters "$voters" \
    --bin-dir /path/to/pinned/weeny/binaries --output "receipt-$voters.jsonl"
done
```
