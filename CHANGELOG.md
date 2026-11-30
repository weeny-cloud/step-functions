# Changelog

## Unreleased

- Truncate fractional retry backoff to whole seconds and renew the configured execution timeout on redrive.
- Isolate execution history by state machine incarnation and allow execution names to be reused after the machine is recreated.

## 0.3.0

- Preserve JSONata Choice passthrough and match execution behavior for JSONata Fail and Catch in TestState. Reserve nesting space for assigned variables in persisted execution records.

- Add durable state machine and Activity tags, broader JSONPath with intrinsic functions, and bounded JSONata evaluation with assignments that survive restart.
- Align Activity heartbeat, closed-token errors, and SQS callback history with the tested AWS behavior.
- Add alias names, zero redrive counts, version quotas, deletion status, and broader validation, pagination, and TestState inspection.
- Verify the scheduled receipt across all four Weeny services, three-voter failover with snapshot recovery, and disk-full recovery on Linux.
- Record AWS Emulator and LocalStack comparisons and remaining gaps. [Compatibility results](docs/compatibility-results.md)

## 0.2.0

- Add Activity lifecycle and durable worker polling with existing task-token callbacks.
- Test JSONPath states in isolation with inspection data and mock outcomes.
- Run Distributed Map over JSON arrays with separately tracked Standard children, adjustable concurrency and failure limits, and selective redrive.
- Run Synchronous Express workflows with a bounded request and AWS-style terminal results.
- Add signed tests based on four AWS fixtures and verify an Activity claim across voter failover.

## 0.1.0

- Run named Standard workflows through the AWS CLI or SDK, with immutable revisions, published versions, weighted aliases, redrive, and SQS task-token callbacks.
- Execute all eight ASL state types in the supported JSONPath subset, including durable Parallel branches and inline Map iterations.
- Start scheduled runs through Weeny Scheduler and send signed calls to Weeny Queue and EventBridge through operator bindings.
- Use standalone SQLite or deploy three Raft voters with snapshot catch-up and member replacement.
- Install checksummed Linux artifacts with systemd. Use health and metrics endpoints, a stopped-service SQLite backup and restore command, and bounded history retention.
