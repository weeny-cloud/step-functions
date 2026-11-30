# Verification, 30 November 2026

The scheduled receipt completed on the four local Weeny services. The same ASL, with its queue URL changed to the emulator queue, also succeeded against AWS Emulator v1.0.888. Both runs produced a receipt job, a correlated EventBridge event and 18 history events. The Weeny run started from a real Scheduler occurrence. The emulator integration run used a direct signed StartExecution. [Weeny observation](scheduled-receipt.json) · [Emulator observation](emulator-receipt.json)

## AWS recordings and the emulator

The comparison used boto3 and botocore 1.40.72 with SigV4. The Weeny endpoint validated its configured key. The emulator ran with authentication enabled, generated credentials and its generated TLS CA. The official Linux ARM64 executable reported v1.0.888 and commit `4ac1a57c07a08ace1df0d580b532146ad5ccc77a`. The cached official ARM64 RPM used for this run had SHA-256 `cc3efbd9e4a78aa3edf658e3cb71ea030ffbf115c28cd78bf8de88736aff8d0d`. [AWS release](https://github.com/aws/aws-emulator/releases/tag/v1.0.888) · [AWS Docker instructions](https://docs.aws.amazon.com/emulator/latest/userguide/getting-started-docker.html)

Five pinned AWS evaluation fixtures supplied 25 Step Functions requests per endpoint. Three fixtures are labeled `recorded` (22 requests), the invalid operation probe is labeled `simparityprobe` (one request), and the state machine defaults case is labeled `behavioral-conversion` (two requests). We verified all five files against their upstream Git blob hashes. The harness compared HTTP status, recorded headers, modeled SDK fields, dates, error codes and messages. It rebound generated names and dates, respected absent fields and shape assertions, and checked equality for repeated dates. It omitted raw Smithy type annotations that boto3 strips. Setup requests marked status-only were graded on status. IAM setup and machine deletion are outside the Step Functions comparison. AWS observations are from the upstream suite. [Fixture provenance](../tests/fixtures/README.md) · [Per-call results](comparison.json)

| Source of difference | Observed result |
| --- | --- |
| Emulator versus AWS fixture expectations | 24 of 25 requests matched. The emulator returned HTTP 200 for a definition containing `aws-sdk:sqs:noSuchOperation`. The upstream probe expects HTTP 400 with `InvalidDefinition`; the published emulator release score records the same mismatch. |
| Weeny versus AWS fixture expectations | 23 of 25 requests matched all compared fields. Weeny returned the expected HTTP status and error code in all 25. Its invalid-task diagnostic names the unsupported Task resource more briefly. An aborted execution reports `NOT_REDRIVABLE` with a local reason because this service has no redrive operation. AWS reports `REDRIVABLE`. |
| Weeny versus emulator integration output | Both sent the receipt and event with matching business data. The emulator included `SdkHttpMetadata` and `SdkResponseMetadata` in the successful SQS result. Weeny exposes the SQS service response fields. |
| JSONPath failures | A missing Task parameter path produced `States.Runtime` on both systems, consistent with AWS's recorded missing-parameter example. For a Pass writing `$.score` into a scalar input, the emulator reported `States.ReferencePathConflict`. Weeny uses the ASL-specified `States.ResultPathMatchFailure`. The scalar-merge comparison has no paired live AWS observation. |

The missing-parameter recording uses a Lambda Task. We applied its pre-dispatch result to an SQS Task with the same missing-path condition. The published ASL names a missing template selection `States.ParameterPathFailure`. The Weeny SDK behavior follows the AWS recording here. The two systems' error messages differ. [Paired JSONPath probe](path-errors.json) The example KMS and logging fields returned by DescribeStateMachine preserve the AWS default response shape. Local storage protection comes from the host. [Recorded runtime error](https://github.com/aws/aws-emulator-evaluation-suite/blob/5861b9208a1a9c5665cd634c68f00fb562bc7088/wire/stepfunctions/runtime-error-bypasses-catch-and-redrive.json) · [ASL runtime errors](https://states-language.net/#jsonpath-runtime-errors)

To repeat the comparison, run the pinned emulator on a local port with authentication enabled. Pass its generated directory, named after that port. The tooling connects to loopback, uses the generated CA and credentials, and runs against disposable local resources.

```sh
aws-emulator --version
aws-emulator --port 19397 --bind 127.0.0.1 --telemetry off
# In a separate terminal, inside the repository
export WORKFLOW_BIN=target/release/weeny-step-functions
python tests/compare.py --emulator-dir "$HOME/.aws/emulator/19397" --check
python tests/emulator_receipt.py "$HOME/.aws/emulator/19397"
```

## Restart and failure boundaries

The Rust suite covers ResultPath merging, the inclusive payload quota and the persisted JSON decoder's nesting boundary. The live SDK suite uses disposable processes and SQLite directories. It passed all 12 tests. [Rust tests](../src/asl.rs) · [SDK tests](../tests/test_workflow.py)

| Boundary exercised | Observed invariant |
| --- | --- |
| Sixteen concurrent starts with one name, followed by a kill in Wait | One ARN. Restart retained the deadline, state history and final output. |
| Kill after a sink received the request and before its response was committed | With an explicit ambiguity retrier the sink received two attempts. A second restart retained the retry. Without that retrier there was one call and a failed run carrying `Weeny.AmbiguousTask`. |
| Stop during an accepted but unfinished call | The late response could not advance the run. The aborted status, final history event and original stop time survived restart. |
| HTTP 200 with an EventBridge entry failure | Catch received `EventBridge.FailedEntry`. A missing operator binding made zero additional external calls. |
| Invalid definitions, missing variables, quotas and destination errors | Unsupported definitions failed creation. Runtime path errors terminated their run. A quota error matched an explicitly named catcher and bypassed the wildcard. |
| Stored-data and history limits | A nested intermediate value failed its own execution and the next run completed. Large history pages resumed without gaps. Synthetic near-limit snapshots verified a successful 25,000th event, history exhaustion and timeout across restart. |
| Access and ownership | A bad signature failed. A second process could not open the same store. A pagination token with changed data options failed validation. |

SIGKILL tests establish process-crash recovery. An oversized connector success response also exercised an explicit quota retrier after the sink had accepted the first call. The sink received the same business ID twice and the run completed on its second response. The clock and counter edge cases use a stopped database with a backdated start or a preseeded counter. Physical power loss, volume loss, failover between hosts and replication were outside these checks.

## Initial release measurements

The following figures describe the initial four-worker implementation. The subsequent dispatcher change has its own before-and-after comparison with a fresh baseline. [Peer benchmarks and current measurements](performance.md)

The workload uses a signed StartExecution per order followed by Choice, Wait, SQS SendMessage, EventBridge PutEvents and Succeed. Every input includes a 1,024-byte customer note. The Queue and EventBridge processes store and deliver real messages. The EventBridge rule forwards each outcome to a second queue. A single scheduled run verifies both messages before each benchmark invocation. The timed batches start directly through the Step Functions API.

Conditions were an Apple M3 Max with 14 CPU cores and 36 GiB RAM running macOS 15.7.4, local APFS storage, Rust 1.100.1 release builds, bundled SQLite 3.50.2, WAL, synchronous FULL and fullfsync. All processes and SDK clients communicated over loopback. Each workload used 16 closed-loop clients, four workflow workers, four warm-up runs and 200 measured completions. The client polled DescribeExecution every 20 ms between responses. Completion latency includes the Start request, the workflow, the configured wait and polling delay. Percentiles use nearest rank. These are workstation measurements for this workload. [Reference service revisions](../tests/reference-revisions.txt) · [Raw results](benchmark.json)

| Configured wait | Executions/s | Start p50 / p95 / p99 (ms) | Observed completion p50 / p95 / p99 (ms) |
| --- | ---: | --- | --- |
| 1 s | 12.05 | 24.95 / 64.62 / 78.86 | 1248.26 / 1654.91 / 1781.47 |
| 0 s | 17.49 | 37.57 / 74.23 / 89.12 | 902.67 / 1044.85 / 1072.95 |

```sh
WORKFLOW_BIN=target/release/weeny-step-functions python tests/stack.py \
  --bin-dir /path/to/pinned-weeny-binaries --benchmark 200 --concurrency 16
```

## Review and platform checks

An independent reviewer received the repository path and scope with no implementation conversation. Confirmed findings led to bounded template expansion, validated nesting before commit, exact quota-error matching, byte-bounded history pages, the Standard lifetime and history limits, and stricter fixture comparisons. We added regression cases for those paths and reran the affected checks. A follow-up SDK probe informed the documented JSONPath error behavior. The reviewer rechecked the changes and reported no remaining blocker in the original findings. We added the suggested oversized-connector retry case and reran the suite. [AWS quotas](https://docs.aws.amazon.com/step-functions/latest/dg/service-quotas.html) · [AWS error handling](https://docs.aws.amazon.com/step-functions/latest/dg/concepts-error-handling.html)

Formatting, Clippy with warnings denied, Rust tests and the optimized build passed locally. Linux ARM64 was built in a network-disabled container with the locked, vendored dependencies. The SDK fixture replay was also exercised against the Linux service. GitHub Actions is configured for Linux ARM64 and AMD64. Hosted CI, Linux AMD64 execution and production capacity remain unverified. [CI definition](../.github/workflows/linux.yml)

The implementation follows the upstream Queue and EventBridge WAL durability settings and adapts the MIT-licensed SigV4 helper from EventBridge. The Queue, Scheduler and EventBridge sources informed the binding model, role scope, target delivery and locked-release checks. [Queue](https://github.com/weeny-cloud/queue) · [Scheduler](https://github.com/weeny-cloud/scheduler) · [EventBridge](https://github.com/weeny-cloud/eventbridge) · [ASL](https://states-language.net/) · [StartExecution API](https://docs.aws.amazon.com/step-functions/latest/apireference/API_StartExecution.html)
