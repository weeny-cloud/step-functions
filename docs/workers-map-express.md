# Activities, state testing, Distributed Map, and Express

The service exposes all 37 Step Functions CLI operation names. TagResource, UntagResource and ListTagsForResource manage local State Machine and Activity metadata. The supported execution options are listed below and in the [Standard compatibility notes](standard-release.md).

## Activity workers

Create an Activity with `aws stepfunctions create-activity --name receipts`, then set the `Resource` of a Task to the returned Activity ARN. A worker calls `get-activity-task --activity-arn "$ACTIVITY_ARN" --worker-name receipts-1`. Set its SDK read timeout to at least 65 seconds. A poll with no work expires after 60 seconds. With work it returns the JSON input and token.

The claim is committed before the worker receives a token. The worker sends task success, failure, or heartbeat through the existing signed API. Timeout and heartbeat clocks start at claim. An abandoned claim remains assigned until its deadline. Configure ASL retries to schedule a new attempt with a new token. Deleting an Activity stops new claims and invalidates outstanding tokens. A consumed, aborted or expired token returns TaskTimedOut while its execution is retained. A live claim revoked by Activity deletion returns TaskDoesNotExist. An Activity heartbeat lapse reports States.Timeout to Retry and Catch. Use a stable business ID when retrying work with an uncertain external result.

## Test a state

Supported JSONPath and JSONata states can be tested without creating an execution. Use `stateName` to select one state from a full definition. DEBUG or TRACE includes the input and result transformations that were applicable. Live Task tests require the configured role and can call the operator-bound SQS or EventBridge destination. Use a mock for an isolated test with a synthetic Task response. Callback Tasks, Activities, Parallel and Map require a mock. Mock payload validation covers selected response fields for Lambda, DynamoDB and Glue. Full AWS service-model validation and JSONPath workflow variables remain outside this subset.

```sh
export AWS_DISABLE_HOST_PREFIX_INJECTION=true
aws stepfunctions test-state --endpoint-url "$WORKFLOW_ENDPOINT" \
  --definition '{"Type":"Pass","Result":{"local":true}}' --input '{}'
```

For boto3, use `botocore.config.Config(inject_host_prefix=False)` with a custom endpoint. When host prefix injection is enabled, configure both the API hostname and its `sync-` prefixed hostname on the listener's DNS, TLS certificate, and proxy. Preserve the signed host header. [Host-prefix configuration](https://docs.aws.amazon.com/emulator/latest/userguide/)

## Distributed Map

A Standard state machine can set the Map's `ItemProcessor.ProcessorConfig` to `{"Mode":"DISTRIBUTED","ExecutionType":"STANDARD"}`. Supply items as an input JSON array through `ItemsPath`. Optional concurrency and failure count/percentage settings support their JSONPath forms. The engine commits Map Runs and child progress through the same store as Standard executions. A child is separately describable and has its own history.

Use `list-map-runs --execution-arn "$EXECUTION_ARN"`, `describe-map-run --map-run-arn "$MAP_RUN_ARN"`, and `list-executions --map-run-arn "$MAP_RUN_ARN"`. Use `update-map-run` to alter concurrency or failure thresholds while a Map Run is active. A lower limit applies to new child starts. Redrive the parent to resume unsuccessful children. Successes stay in the result and history. The supported workload is bounded to 1,000 items and the configured payload limits. S3 ItemReader and ResultWriter, item batching and Express children are outside this release.

## Synchronous Express

Create a machine with `--type EXPRESS` and call `start-sync-execution`. The signed response includes terminal status and output or error. Billing details report local elapsed time in 100 ms units and the 64 MiB AWS minimum as an estimate. Workflow failures and workflow timeouts return HTTP 200. Set SDK and reverse-proxy timeouts to accommodate the workflow, up to five minutes. The listener admits up to 64 simultaneous Express requests per process.

```sh
export AWS_DISABLE_HOST_PREFIX_INJECTION=true
aws stepfunctions start-sync-execution --endpoint-url "$WORKFLOW_ENDPOINT" \
  --state-machine-arn "$EXPRESS_ARN" --input '{"order":"example-7"}'
```

Each call has its own execution ARN and in-memory state. A repeated call can perform the work again. Express has no durable history or failover replay, and an external service might finish after the response is lost. Activity and callback Tasks and Distributed Map are available on Standard machines. This endpoint supports synchronous Express starts.

## Upgrade

For standalone, stop the process and take a backup before replacing the executable. For a cluster, drain traffic and update all three voters together. This version reads older snapshots and adds resource tags and closed-task token records. Keep a prior-version backup until the cluster has recovered and the upgrade is accepted. [Operations](operations.md)
