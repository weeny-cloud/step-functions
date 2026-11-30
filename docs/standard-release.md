# Standard release scope

The service implements 24 of the 37 operations in the AWS Step Functions CLI reference, with the request and response subsets below. [AWS CLI commands](https://docs.aws.amazon.com/cli/latest/reference/stepfunctions/)

| Area | Operations and behavior |
| --- | --- |
| State machine lifecycle | Create, Describe, List, Update, Delete, ValidateStateMachineDefinition and DescribeStateMachineForExecution. Updates affect new starts immediately and leave existing execution revisions intact. Delete removes the machine from discovery and admission immediately. Execution history and pinned definitions survive deletion. The validator reports errors for this implementation's supported ASL subset. |
| Standard executions | Start, Describe, List, Stop, GetExecutionHistory and Redrive. List supports state machine, alias or version scope and status filtering. It uses a signed 24-hour pagination token tied to the original filters. Redrive appends to the original execution, reuses its pinned definition, honors a 14-day window and preserves successful branches and iterations. Its idempotency token is retained for the last ten redrives within 15 minutes. |
| Versions and aliases | Publish, List and Delete version. Create, Describe, List, Update and Delete alias. An alias can route to one or two published revisions. Qualified starts record the selected version and alias. A version in use by an alias cannot be deleted. |
| Task callbacks | SendTaskSuccess, SendTaskFailure and SendTaskHeartbeat for the optimized SQS callback integration. AWS Activity workers and generic task dispatch are outside this API slice. |
| ASL | Pass, Task, Choice, Wait, Succeed, Fail, Parallel and inline Map. JSONPath uses the reference-path and Choice subset in the README. Inline Map supports ItemProcessor, legacy Iterator, ItemsPath, ItemSelector, MaxConcurrency and a local limit of 1,000 items. Parallel supports up to 40 branches. The 256 KiB state data limit and 25,000-event execution history limit apply. A fan-out cannot materialize more than 10 MiB of aggregate branch inputs or outputs. |
| Integrations | Optimized SQS SendMessage and SQS SendMessage with task token, plus EventBridge PutEvents. Credentials and endpoints are taken from exact operator bindings. |

Express, JSONata, general JSONPath queries and intrinsics, Distributed Map, tags, TestState, Activity workers, arbitrary AWS SDK integrations, AWS IAM, CloudWatch and KMS remain outside scope. History detail, error text, metadata and limits can differ from AWS beyond the AWS-recorded probes. This is a portable Standard implementation for Weeny.

## Release verification

The signed regression suite exercises version pinning through update and delete, pagination, alias swaps, callback recovery, ordered nested fan-out and selective branch redrive. A three-member run verifies election after leader death during a durable Wait and an accepted external call, preservation of the acknowledged execution and explicit ambiguity for the unresolved call. It replaces a failed voter using a snapshot and fails over again with the replacement in the surviving majority. A lone member refuses writes and reports unavailable readiness.

The recorded AWS fixture comparison includes five cases and 25 requests. Weeny matches 24 on all compared fields and all 25 on status and error code. The remaining difference is the diagnostic for an unsupported task resource. The peer throughput report describes the earlier standalone build. Cluster latency and throughput have separate failure and persistence conditions. [AWS fixture details](verification.md) · [Standalone benchmark](performance.md)
