# Changelog

## 0.1.0

- Run named Standard workflows through the AWS CLI or SDK, with immutable revisions, published versions, weighted aliases, redrive, and SQS task-token callbacks.
- Execute all eight ASL state types in the supported JSONPath subset, including durable Parallel branches and inline Map iterations.
- Start scheduled runs through Weeny Scheduler and send signed calls to Weeny Queue and EventBridge through operator bindings.
- Use standalone SQLite or deploy three Raft voters with snapshot catch-up and member replacement.
- Install checksummed Linux artifacts with systemd. Use health and metrics endpoints, a stopped-service SQLite backup and restore command, and bounded history retention.
