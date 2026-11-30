import json
import os
import shutil
import subprocess
from tempfile import TemporaryDirectory
import unittest

from botocore.exceptions import ClientError

from support import ACCESS, BIN, REGION, ROLE, SECRET, Server
import test_workflow

SQS = test_workflow.SQS

CALLBACK = SQS + ".waitForTaskToken"


class Catalog(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.s = Server(tmp.name).start()
        self.addCleanup(self.s.kill)

    def definition(self, value):
        return json.dumps(
            {
                "StartAt": "finish",
                "States": {"finish": {"Type": "Pass", "Result": value, "End": True}},
            }
        )

    def test_list_update_and_delete_preserve_execution_definition(self):
        s = self.s
        original = json.dumps(
            {
                "StartAt": "wait",
                "States": {
                    "wait": {"Type": "Wait", "Seconds": 1, "Next": "finish"},
                    "finish": {"Type": "Pass", "Result": "old", "End": True},
                },
            }
        )
        assert (
            s.client.validate_state_machine_definition(definition=original)["result"]
            == "OK"
        )
        assert (
            s.client.validate_state_machine_definition(definition="{}")["result"]
            == "FAIL"
        )
        a = s.client.create_state_machine(
            name="alpha", roleArn=ROLE, definition=original
        )["stateMachineArn"]
        s.create({"done": {"Type": "Succeed"}}, "bravo")
        page = s.client.list_state_machines(maxResults=1)
        self.assertEqual(page["stateMachines"][0]["name"], "alpha")
        nxt = s.client.list_state_machines(maxResults=1, nextToken=page["nextToken"])
        self.assertEqual(nxt["stateMachines"][0]["name"], "bravo")
        with self.assertRaises(ClientError) as error:
            s.client.list_state_machines(maxResults=2, nextToken=page["nextToken"])
        self.assertEqual(error.exception.response["Error"]["Code"], "InvalidToken")

        old_run = s.run(a, "old")
        newer = self.definition("new")
        updated = s.client.update_state_machine(stateMachineArn=a, definition=newer)
        new_run = s.run(a, "new")
        self.assertEqual(json.loads(s.finished(new_run)["output"]), "new")
        self.assertEqual(
            s.client.describe_state_machine_for_execution(executionArn=new_run)[
                "revisionId"
            ],
            updated["revisionId"],
        )
        s.kill()
        s.start()
        s.client.delete_state_machine(stateMachineArn=a)
        self.assertEqual(s.client.describe_state_machine(stateMachineArn=a)["status"], "DELETING")
        with self.assertRaises(s.client.exceptions.StateMachineDeleting):
            s.run(a, "deleted")
        self.assertEqual(
            s.client.describe_state_machine_for_execution(executionArn=old_run)[
                "definition"
            ],
            original,
        )
        self.assertEqual(json.loads(s.finished(old_run)["output"]), "old")
        s.client.create_state_machine(
            name="alpha", roleArn=ROLE, definition=self.definition("recreated")
        )
        self.assertEqual(
            json.loads(s.finished(s.run(a, "recreated"))["output"]), "recreated"
        )
        runs = s.client.list_executions(stateMachineArn=a, statusFilter="SUCCEEDED")[
            "executions"
        ]
        self.assertEqual({run["name"] for run in runs}, {"old", "new", "recreated"})

    def test_revision_and_alias_routing(self):
        s = self.s
        root = s.client.create_state_machine(
            name="routed", roleArn=ROLE, definition=self.definition(1), publish=True
        )
        base, first = root["stateMachineArn"], root["stateMachineVersionArn"]
        second = s.client.update_state_machine(
            stateMachineArn=base, definition=self.definition(2), publish=True
        )["stateMachineVersionArn"]
        route = lambda version: {"stateMachineVersionArn": version, "weight": 100}
        alias = s.client.create_state_machine_alias(
            name="LIVE", routingConfiguration=[route(first)]
        )["stateMachineAliasArn"]
        self.assertEqual(
            s.client.describe_state_machine_alias(stateMachineAliasArn=alias)[
                "routingConfiguration"
            ],
            [route(first)],
        )
        early = s.run(alias, "early")
        s.client.update_state_machine_alias(
            stateMachineAliasArn=alias, routingConfiguration=[route(second)]
        )
        late = s.run(alias, "late")
        outputs = [s.finished(r) for r in [early, late]]
        self.assertEqual([json.loads(r["output"]) for r in outputs], [1, 2])
        self.assertEqual(
            [r["stateMachineVersionArn"] for r in outputs], [first, second]
        )
        self.assertTrue(all(r["stateMachineAliasArn"] == alias for r in outputs))
        self.assertEqual(
            len(s.client.list_executions(stateMachineArn=alias)["executions"]), 2
        )
        self.assertEqual(
            len(s.client.list_executions(stateMachineArn=first)["executions"]), 1
        )
        self.assertEqual(
            len(
                s.client.list_state_machine_versions(stateMachineArn=base)[
                    "stateMachineVersions"
                ]
            ),
            2,
        )
        self.assertEqual(
            s.client.list_state_machine_aliases(stateMachineArn=base)[
                "stateMachineAliases"
            ][0]["stateMachineAliasArn"],
            alias,
        )
        with self.assertRaises(s.client.exceptions.ConflictException):
            s.client.delete_state_machine_version(stateMachineVersionArn=second)
        s.client.delete_state_machine_alias(stateMachineAliasArn=alias)
        s.client.delete_state_machine_version(stateMachineVersionArn=second)
        self.assertEqual(json.loads(s.finished(s.run(first, "direct"))["output"]), 1)

    def test_standalone_backup_restores_committed_runs(self):
        s = self.s
        a = s.create({"done": {"Type": "Succeed"}})
        e = s.run(a)
        self.assertEqual(s.finished(e)["status"], "SUCCEEDED")
        data = s.directory / "data"
        backup = s.directory / "backup.sqlite"
        busy = subprocess.run(
            [BIN, "backup", data, backup], capture_output=True, timeout=5
        )
        self.assertNotEqual(busy.returncode, 0)
        self.assertFalse(backup.exists())
        history = s.history(e)
        s.kill()
        subprocess.run([BIN, "backup", data, backup], check=True, timeout=5)
        restored = s.directory / "restored"
        restored.mkdir()
        subprocess.run(
            [BIN, "restore", backup, restored / "data"], check=True, timeout=5
        )
        other = Server(restored).start()
        self.addCleanup(other.kill)
        self.assertEqual(other.describe(e)["status"], "SUCCEEDED")
        self.assertEqual(other.history(e), history)

    def test_signed_cli_lifecycle(self):
        executable = shutil.which("aws")
        if executable is None and not os.getenv("CI"):
            self.skipTest("AWS CLI v2 is unavailable")
        self.assertIsNotNone(executable)
        s = self.s
        env = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")}
        env.update(
            AWS_ACCESS_KEY_ID=ACCESS,
            AWS_SECRET_ACCESS_KEY=SECRET,
            AWS_DEFAULT_REGION=REGION,
            AWS_EC2_METADATA_DISABLED="true",
            AWS_CONFIG_FILE="/dev/null",
            AWS_SHARED_CREDENTIALS_FILE="/dev/null",
            AWS_MAX_ATTEMPTS="1",
        )

        def cli(name, *args):
            completed = subprocess.run(
                [
                    executable,
                    "--no-cli-pager",
                    "--endpoint-url",
                    s.endpoint,
                    "stepfunctions",
                    name,
                    *args,
                ],
                env=env,
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr)
            return json.loads(completed.stdout or "{}")

        a = cli(
            "create-state-machine",
            "--name",
            "cli",
            "--role-arn",
            ROLE,
            "--definition",
            self.definition(3),
        )["stateMachineArn"]
        self.assertEqual(
            cli("list-state-machines")["stateMachines"][0]["stateMachineArn"], a
        )
        self.assertEqual(
            cli("describe-state-machine", "--state-machine-arn", a)["type"], "STANDARD"
        )
        cli(
            "update-state-machine",
            "--state-machine-arn",
            a,
            "--definition",
            self.definition(4),
        )
        execution = cli("start-execution", "--state-machine-arn", a, "--name", "cli")[
            "executionArn"
        ]
        self.assertEqual(
            json.loads(
                cli("describe-execution", "--execution-arn", execution)["output"]
            ),
            4,
        )
        self.assertEqual(
            cli("list-executions", "--state-machine-arn", a)["executions"][0][
                "executionArn"
            ],
            execution,
        )
        self.assertEqual(
            cli("get-execution-history", "--execution-arn", execution)["events"][-1][
                "type"
            ],
            "ExecutionSucceeded",
        )
        self.assertEqual(
            cli("describe-state-machine-for-execution", "--execution-arn", execution)[
                "definition"
            ],
            self.definition(4),
        )
        cli("stop-execution", "--execution-arn", execution)
        cli("delete-state-machine", "--state-machine-arn", a)
        self.assertFalse(cli("list-state-machines")["stateMachines"])


class Standard(unittest.TestCase):
    setUp = test_workflow.Workflow.setUp

    def test_callback_heartbeat_failure_and_recovery(self):
        s = self.server
        self.responses = [
            (200, {"MessageId": "dispatched"}, True),
            (200, {"MessageId": "again"}, False),
        ]
        callback = dict(
            Type="Task",
            Resource=CALLBACK,
            TimeoutSeconds=10,
            HeartbeatSeconds=4,
            Parameters={
                "QueueUrl": "receipt",
                "MessageBody": {"token.$": "$$.Task.Token"},
            },
            End=True,
        )
        machine = s.create({"work": callback})
        first = s.run(machine, "one")
        self.assertTrue(self.received.wait(4))
        token = json.loads(self.calls[0]["MessageBody"])["token"]
        s.client.send_task_heartbeat(taskToken=token)
        s.kill()
        self.release.set()
        s.start()
        self.assertEqual(s.describe(first)["status"], "RUNNING")
        s.client.send_task_success(taskToken=token, output='{"receipt":"ok"}')
        self.assertEqual(json.loads(s.finished(first)["output"]), {"receipt": "ok"})
        with self.assertRaises(s.client.exceptions.TaskTimedOut):
            s.client.send_task_success(taskToken=token, output="null")
        self.received.clear()
        second = s.run(machine, "two")
        self.assertTrue(self.received.wait(4))
        second_token = json.loads(self.calls[1]["MessageBody"])["token"]
        self.assertNotEqual(token, second_token)
        s.client.send_task_failure(
            taskToken=second_token, error="ReceiptRejected", cause="worker refused"
        )
        self.assertEqual(s.finished(second)["error"], "ReceiptRejected")
        self.assertEqual(len(self.calls), 2)

    def test_nested_parallel_and_inline_map_preserve_order(self):
        s = self.server
        processor = {
            "ProcessorConfig": {"Mode": "INLINE"},
            "StartAt": "value",
            "States": {
                "value": {
                    "Type": "Pass",
                    "Parameters": {"double.$": "$.value", "index.$": "$.index"},
                    "End": True,
                }
            },
        }
        states = {
            "parallel": {
                "Type": "Parallel",
                "Branches": [
                    {
                        "StartAt": "mapped",
                        "States": {
                            "mapped": {
                                "Type": "Map",
                                "ItemsPath": "$.numbers",
                                "MaxConcurrency": 1,
                                "ItemSelector": {
                                    "value.$": "$$.Map.Item.Value",
                                    "index.$": "$$.Map.Item.Index",
                                },
                                "ItemProcessor": processor,
                                "End": True,
                            }
                        },
                    },
                    {
                        "StartAt": "other",
                        "States": {
                            "other": {"Type": "Pass", "Result": "other", "End": True}
                        },
                    },
                ],
                "End": True,
            }
        }
        run = s.run(s.create(states), data='{"numbers":[4,3,2,1]}')
        state = s.finished(run)
        self.assertEqual(state["status"], "SUCCEEDED", state)
        self.assertEqual(
            json.loads(state["output"]),
            [[{"double": v, "index": i} for i, v in enumerate([4, 3, 2, 1])], "other"],
        )
        events = s.history(run)
        self.assertEqual([e["id"] for e in events], list(range(1, len(events) + 1)))
        self.assertEqual(sum(e["type"] == "MapIterationSucceeded" for e in events), 4)

    def test_redrive_reruns_only_unsuccessful_parallel_branch(self):
        s = self.server
        self.responses = [
            (200, {"MessageId": "one"}, False),
            (400, {}, False),
            (200, {"MessageId": "two"}, False),
        ]
        task1 = dict(
            self.task, Parameters={"QueueUrl": "receipt", "MessageBody": "first"}
        )
        task2 = dict(
            self.task, Parameters={"QueueUrl": "receipt", "MessageBody": "second"}
        )
        machine = s.create(
            {
                "both": {
                    "Type": "Parallel",
                    "Branches": [
                        {"StartAt": "first", "States": {"first": task1}},
                        {
                            "StartAt": "delay",
                            "States": {
                                "delay": {
                                    "Type": "Wait",
                                    "Seconds": 1,
                                    "Next": "second",
                                },
                                "second": task2,
                            },
                        },
                    ],
                    "End": True,
                }
            }
        )
        a = s.run(machine)
        self.assertEqual(s.finished(a)["status"], "FAILED")
        s.kill()
        s.start()
        self.assertEqual(s.describe(a)["redriveStatus"], "REDRIVABLE")
        accepted = s.client.redrive_execution(executionArn=a, clientToken="retry-once")
        self.assertEqual(
            s.client.redrive_execution(executionArn=a, clientToken="retry-once")[
                "redriveDate"
            ],
            accepted["redriveDate"],
        )
        result = s.finished(a)
        self.assertEqual(result["status"], "SUCCEEDED", result)
        self.assertEqual(result["redriveCount"], 1)
        self.assertEqual(
            [call["MessageBody"] for call in self.calls], ["first", "second", "second"]
        )
