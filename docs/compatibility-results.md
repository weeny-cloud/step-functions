# Step Functions 0.3 compatibility

The verified Weeny workflow starts from a Scheduler occurrence, waits, queues a receipt job, and routes the correlated outcome through EventBridge. Signed SDK tests also cover Activity workers, execution inspection, restart recovery, and three-voter failover with snapshot replacement. [Run the scheduled example](../README.md#scheduled-receipts) · [Operation coverage](standard-release.md)

## Comparison results

The 0.3 comparison candidate (`326146b`) used AWS Emulator v1.0.918 as the local reference and the public AWS evaluation suite at revision `5861b9208a1a9c5665cd634c68f00fb562bc7088`. Wire cases and the shared behavioral cohort used live emulator results. The full emulator behavioral score is from the release's published results. The follow-up fixes for JSONata Choice, Fail, Catch, and persisted variables were verified in the release regression suite. [AWS Emulator release](https://github.com/aws/aws-emulator/releases/tag/v1.0.918) · [Evaluation suite revision](https://github.com/aws/aws-emulator-evaluation-suite/tree/5861b9208a1a9c5665cd634c68f00fb562bc7088)

| Corpus | Weeny 0.2.0 | Weeny 0.3.0 candidate | AWS Emulator v1.0.918 |
| --- | ---: | ---: | ---: |
| Wire scenarios | 6/108 | 78/108 | 92/108 |
| Recorded AWS wire subset | 4/27 | 19/27 | 24/27 |
| Shared behavioral cohort | 7/163 | 82/163 | 140/163 |
| Full behavioral corpus | 37/871 | 534/871 | 735/871 published |
| LocalStack Activity snapshots | 12/40 | 40/40 | 38/40 |

A case passes when every graded assertion matches. The comparison used signed requests against fresh local services and kept Step Functions requests and assertions intact. Weeny used its configured role for fixture-only IAM setup and the configured account for eligible STS lookups. The score covers this corpus. Individual workloads should be verified with their own definitions, integrations, and failure cases. [Published emulator scores](https://github.com/aws/aws-emulator/releases/download/v1.0.918/scores.json.gz) · [LocalStack snapshot source](https://github.com/localstack/localstack/tree/8b9a79f05846835cf4dff63ab7eefdde9df83783/tests/aws/services/stepfunctions/v2)

Follow-up signed probes found two JSONata Choice differences in AWS Emulator v1.0.918. It applied the top-level `Output` to a matching rule that omitted its own output, and accepted a literal boolean condition at create time but failed when it evaluated the condition. The release follows ASL on both cases. These probes ran against the emulator. [ASL Choice rules](https://states-language.net/spec.html#choice-state)

## Scope and priorities

- The portable starting point is Standard workflows with Activities and operator-bound SQS and EventBridge tasks. Version 0.3 also includes bounded JSONata, inline and array-backed Distributed Map, and synchronous Express. [Worker and execution guide](workers-map-express.md)
- AWS IAM policy evaluation, CloudWatch Logs delivery, customer-managed KMS keys, S3-backed Distributed Map, live Lambda integration, and asynchronous Express are outside the supported release scope.

## Standard runtime follow-up

The follow-up truncates fractional retry delays to whole seconds before capping and jitter, while preserving independent counters per retrier. Redrive renews the configured attempt timeout within the execution's original one-year lifetime. Recreating a state machine starts a fresh execution list and makes previous names reusable. Old runs remain subject to the normal history retention policy. [AWS retry handling](https://docs.aws.amazon.com/step-functions/latest/dg/concepts-error-handling.html) · [AWS redrive semantics](https://docs.aws.amazon.com/step-functions/latest/dg/redrive-executions.html)

The signed follow-up run used 12 selected behavioral fixtures from the same pinned evaluation suite. Each case ran against a fresh endpoint. Weeny used its local role for IAM fixture setup. The Step Functions calls and assertions were unchanged. AWS Emulator ran in fresh ARM64 Linux containers.

| Target | Passed |
| --- | ---: |
| Weeny v0.3.0 | 6/12 |
| Weeny with the runtime fixes | 12/12 |
| AWS Emulator v1.0.918 | 12/12 |

The six previously failing checks cover fractional retry delays, independent retrier backoff, timed-out execution redrive, listings and execution details after recreation, and `PENDING_REDRIVE` validation on a qualified machine ARN. [Pinned behavioral fixtures](https://github.com/aws/aws-emulator-evaluation-suite/tree/5861b9208a1a9c5665cd634c68f00fb562bc7088/behavioral/stepfunctions)
