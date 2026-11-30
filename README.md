# Weeny Step Functions

Run durable, named Standard workflows through the AWS Step Functions CLI or SDK and Amazon States Language. Run one SQLite-backed Weeny instance or three Raft voters. The engine supports all eight state types with JSONPath and bounded JSONata evaluation, including Parallel and inline Map. [Linux downloads](https://github.com/weeny-cloud/step-functions/releases/latest) · [Compatibility](docs/compatibility-results.md) · [Operations](docs/operations.md) · [Architecture](docs/architecture.md)

## Run a workflow

Build with stable Rust. Copy the sample configuration, set a private API key and secret, and keep the data directory on persistent local storage. The queue and bus bindings are needed only for workflows that use them.

```sh
cargo build --release --locked
umask 077
cp examples/config.example.json config.json
# Edit config.json, then start the server.
target/release/weeny-step-functions config.json data
```

Install boto3 in a Python environment and run this example in another terminal. Set the environment credentials to the API principal from your config. The sample listens on port 8620 in us-east-1.

```sh
python -m pip install -r tests/requirements.txt
export AWS_ACCESS_KEY_ID=workflow-local
export AWS_SECRET_ACCESS_KEY='your-private-api-secret'
python - <<'PY'
import boto3, json, time, uuid
sfn = boto3.client("stepfunctions", region_name="us-east-1",
                   endpoint_url="http://127.0.0.1:8620")
definition = {"StartAt":"Pause","States":{
    "Pause":{"Type":"Wait","Seconds":1,"Next":"Done"},
    "Done":{"Type":"Pass","Result":{"received":True},"End":True}}}
machine = sfn.create_state_machine(name="hello", definition=json.dumps(definition),
    roleArn="arn:aws:iam::000000000000:role/workflow")["stateMachineArn"]
print(sfn.describe_state_machine(stateMachineArn=machine)["definition"])
arn = sfn.start_execution(stateMachineArn=machine,name=str(uuid.uuid4()),input="{}")["executionArn"]
while (run := sfn.describe_execution(executionArn=arn))["status"] == "RUNNING":
    time.sleep(.1)
print(run["status"], run.get("output"), run.get("error"))
print([e["type"] for e in sfn.get_execution_history(executionArn=arn)["events"]])
PY
```

Use `stop_execution(executionArn=arn, error="OperatorStop", cause="Cancelled by operator")` to abort an active run. A second stop returns the original stop time. A running execution with the same name and byte-identical input returns the original ARN and start time. A conflicting start or a closed execution name returns `ExecutionAlreadyExists`. After 90 days a new start may reuse a closed name and replace its old history.

## Scheduled receipts

The runnable example starts local copies of Weeny Queue, Scheduler, EventBridge and this service, creates the bindings, and checks delivery at both destinations. Place the three reference executables in one directory. The tested revisions are in [reference-revisions.txt](tests/reference-revisions.txt).

```sh
WORKFLOW_BIN=target/release/weeny-step-functions python tests/stack.py --bin-dir /path/to/weeny-binaries
```

Scheduler sends an occurrence to a Standard queue. A small consumer calls signed `StartExecution` with a name derived from the schedule ARN and scheduled time. It deletes the message after acceptance and checks the stored input if a completed name is redelivered. The workflow waits one second, queues a receipt containing the order and execution ARN, then emits a `ReceiptQueued` event carrying the SQS message ID. An EventBridge rule routes the event to an observation queue. The test reads both messages and checks their correlation. [Workflow](examples/receipt.asl.json) · [Consumer](examples/scheduled_start.py) · [End-to-end setup](tests/stack.py)

For an existing installation, bind Scheduler's role to the start queue, configure a consumer for that queue and machine, and bind the workflow role to the exact receipt queue URL and event bus name. Use this Scheduler target input and supply the order data for your application.

```json
{"schedule":"<aws.scheduler.schedule-arn>","scheduledTime":"<aws.scheduler.scheduled-time>","input":{"order":"order-17","approved":true}}
```

The one-shot consumer reads `AWS_REGION`, `START_QUEUE_URL`, `STATE_MACHINE_ARN` and separate `QUEUE_` and `WORKFLOW_` values for `ENDPOINT`, `ACCESS_KEY` and `SECRET_KEY`. Invoke it in your queue worker loop. Schedule occurrences sharing an ARN and scheduled time share a name. Configure the queue's visibility timeout and redrive policy for your consumer.

## Durability and delivery

The API acknowledges a start after the run and its first history event commit. State transitions, retry counters, absolute wait times and history share SQLite transactions. The server uses WAL, full synchronous commits, fullfsync where supported, a single data-directory owner, and up to four concurrent outbound calls. A dispatcher can commit results for multiple runs together and advance up to eight consecutive local transitions per selected run. HTTP starts after the dispatch transaction commits. A stop fences late results. An external service may still complete a request it already received.

Before a Task sends anything it commits a dispatch record. A process death anywhere between that commit and the result commit produces `Weeny.AmbiguousTask` on recovery. A lost response, a downstream 5xx, or an unreadable success response can also produce this error. A connection failure produces `Weeny.ConnectionError`. Each application-level retry creates a new durable attempt. HTTP retries and redirects are disabled. The request timeout is eight seconds. A nonzero EventBridge failed-entry count raises `EventBridge.FailedEntry` and an ASL retry resends the entire batch. Use a stable business ID or FIFO deduplication where duplicate effects matter.

Run one always-on process with its own persistent directory or three voting members with Raft. Two voters form a quorum. The elected leader applies state transitions and dispatches tasks. [Linux installation, health, failover and backups](docs/operations.md)

For standalone mode, run one process per directory. While suspended it cannot dispatch or wake itself. Overdue waits and retries resume when the process starts. The stopped service can export a consistent SQLite backup and restore it into a fresh directory. The database contains workflow data in plaintext. Use filesystem permissions, encrypted storage as needed, and a TLS reverse proxy for remote clients. A trusted operator controls both binding endpoints and credentials.

## Compatibility

| Area | Implemented slice |
| --- | --- |
| API | All 37 CLI operation names, including Standard workflows, Activities, resource tags, single-state testing, Distributed Map, and Synchronous Express. Individual operations have the limits described here. SigV4, JSON 1.0, one region, account, principal and bound role. Executions use the immutable definition revision selected at start. |
| JSONPath | Reference paths for writes and bounded JSONPath queries for reads, including wildcards, slices and filters. Supports nested templates, the ASL String, Array, Math, JSON, Hash, Base64, and UUID intrinsics, and context paths. |
| JSONata | Bounded JSONata expressions for Assign, Output, Arguments, conditions and supported state settings. Assignments persist through restart and become visible after the state transitions. The engine fixes time and randomness in replicated commands. |
| Choice and Wait | String, numeric, boolean, timestamp, type, presence and wildcard Choice rules, including comparison paths. Seconds, SecondsPath, Timestamp and TimestampPath. |
| Tasks | Optimized SQS SendMessage, SQS SendMessage with a task token, and EventBridge PutEvents. Exact configured destinations, signed requests, JSON message/detail encoding and execution/machine ARNs on outgoing events. Entries in one batch must share endpoint and credentials. |
| Failure handling | Ordered Retry and Catch, ErrorEquals, IntervalSeconds, BackoffRate, MaxAttempts, MaxDelaySeconds and JitterStrategy. Retry budgets reset on each state visit. States.Runtime and reference-path conflicts bypass handlers. States.DataLimitExceeded can be named explicitly. |
| Limits | 256 KiB state data, 1 MiB definition, 25,000 history events, one-year execution deadline, JSON decoder nesting limit and up to 120 reference-path segments. History supports both orders, optional payloads and 24-hour signed pagination tokens. Pages may end early at roughly 1 MiB. |

Definitions support Parallel, inline and Distributed Map, Activity workers and SQS task-token callbacks. Recognized AWS-only Task resources can be stored or tested with mocks. A live Task requires one of the operator-bound SQS or EventBridge connectors or a local Activity. Synchronous Express and single-state testing are also available. [Workers, Map Runs and Express](docs/workers-map-express.md) The CLI lifecycle includes list, update, delete, validation, redrive, versions and aliases. The service expires closed execution history after 90 days. [Operation coverage](docs/standard-release.md) · [Compatibility results and remaining gaps](docs/compatibility-results.md)

## Verification

```sh
cargo fmt -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
cargo build --release --locked
export WORKFLOW_BIN=target/release/weeny-step-functions
python -m unittest discover -s tests -v
python tests/compare.py --check
```

The pull request workflow runs signed CLI and SDK checks, cluster recovery, and the four-service example on Linux ARM64 and AMD64. It packages checksummed binaries, configurations, and a systemd service as CI artifacts. [Linux workflow](.github/workflows/linux.yml)

The peer benchmark runs the same receipt workload on Weeny, Conductor OSS, DBOS and Temporal. It includes latency samples, before-and-after measurements and reproduction commands. [Performance results](docs/performance.md)
