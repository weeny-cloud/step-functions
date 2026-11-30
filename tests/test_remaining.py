from concurrent.futures import ThreadPoolExecutor
import json
from tempfile import TemporaryDirectory
import time
import unittest

from botocore.exceptions import ClientError
from support import ROLE, Server, eventually


def activity_machine(server, activity, **fields):
    return server.create(
        {
            "work": {"Type": "Task", "Resource": activity, **fields, "End": True},
        },
        "activity",
    )


def distributed_machine(server, processor, **fields):
    return server.create(
        {
            "Fanout": {
                "Type": "Map",
                "Label": "fanout",
                "ItemsPath": "$.items",
                "ItemProcessor": {
                    "ProcessorConfig": {
                        "Mode": "DISTRIBUTED",
                        "ExecutionType": "STANDARD",
                    },
                    **processor,
                },
                "End": True,
                **fields,
            },
        },
        "distributed",
    )


class Remaining(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.s = Server(directory.name).start()
        self.addCleanup(self.s.kill)

    def test_activity_claim_is_exclusive_and_survives_restart(self):
        s = self.s
        a = s.client.create_activity(name="orders")
        activity = a["activityArn"]
        self.assertEqual(
            s.client.create_activity(name="orders")["creationDate"], a["creationDate"]
        )
        self.assertEqual(
            s.client.describe_activity(activityArn=activity)["name"], "orders"
        )
        s.client.create_activity(name="z")
        page = s.client.list_activities(maxResults=1)
        assert page["activities"][0]["activityArn"] == activity and page["nextToken"]
        machine = activity_machine(s, activity, TimeoutSeconds=8, HeartbeatSeconds=4)
        with ThreadPoolExecutor(2) as pool:
            pending = [
                pool.submit(
                    s.client.get_activity_task,
                    activityArn=activity,
                    workerName=f"worker-{i}",
                )
                for i in range(2)
            ]
            time.sleep(0.2)
            assert not any(p.done() for p in pending)
            runs = {
                i: s.run(machine, f"run-{i}", json.dumps({"id": i})) for i in range(2)
            }
            tasks = [response.result(timeout=8) for response in pending]
        assert len({task["taskToken"] for task in tasks}) == 2
        assert {json.loads(task["input"])["id"] for task in tasks} == {0, 1}
        s.kill()
        s.start()
        for task in tasks:
            token = task["taskToken"]
            order = json.loads(task["input"])["id"]
            s.client.send_task_heartbeat(taskToken=token)
            s.client.send_task_success(
                taskToken=token, output=json.dumps({"done": order})
            )
            done = s.finished(runs[order])
            assert done["status"] == "SUCCEEDED"
            assert json.loads(done["output"]) == {"done": order}
            assert {"ActivityScheduled", "ActivityStarted", "ActivitySucceeded"} <= {
                h["type"] for h in s.history(runs[order])
            }
            with self.assertRaises(s.client.exceptions.TaskDoesNotExist):
                s.client.send_task_success(taskToken=token, output="null")
        s.client.delete_activity(activityArn=activity)
        with self.assertRaises(s.client.exceptions.ActivityDoesNotExist):
            s.client.get_activity_task(activityArn=activity)

    def test_activity_timeout_starts_at_claim_and_delete_fences_token(self):
        s = self.s
        ar = s.client.create_activity(name="timed")["activityArn"]
        machine = activity_machine(s, ar, TimeoutSeconds=1)
        first = s.run(machine, "scheduled")
        eventually(
            lambda: any(e["type"] == "ActivityScheduled" for e in s.history(first))
        )
        time.sleep(1.1)
        self.assertEqual(s.describe(first)["status"], "RUNNING")
        lease = s.client.get_activity_task(activityArn=ar)
        s.client.send_task_success(taskToken=lease["taskToken"], output="null")
        self.assertEqual(s.finished(first)["status"], "SUCCEEDED")
        second = s.run(machine, "revoked")
        lease = s.client.get_activity_task(activityArn=ar)
        s.client.delete_activity(activityArn=ar)
        with self.assertRaises(s.client.exceptions.TaskDoesNotExist):
            s.client.send_task_success(taskToken=lease["taskToken"], output="null")
        self.assertEqual(s.finished(second)["error"], "States.Timeout")

    def test_test_state_immediate_and_mocked_catch(self):
        s = self.s
        test = s.client.test_state
        result = test(
            definition=json.dumps({"Type": "Pass", "Result": {"simulated": True}}),
            input="{}",
        )
        assert result["status"] == "SUCCEEDED" and json.loads(result["output"]) == {
            "simulated": True
        }
        state = {
            "Type": "Choice",
            "Choices": [{"Variable": "$.n", "NumericGreaterThan": 10, "Next": "Big"}],
            "Default": "Small",
        }
        result = test(
            definition=json.dumps(state), input='{"n": 42}', inspectionLevel="DEBUG"
        )
        assert result["nextState"] == "Big" and result["output"] == '{"n": 42}'
        assert result["inspectionData"]["afterInputPath"] == '{"n": 42}'
        task = {
            "Type": "Task",
            "Resource": "arn:aws:states:::sqs:sendMessage",
            "End": True,
            "Retry": [
                {
                    "ErrorEquals": ["Custom.Transient"],
                    "MaxAttempts": 1,
                    "IntervalSeconds": 3,
                }
            ],
            "Catch": [
                {
                    "ErrorEquals": ["Custom.Transient"],
                    "Next": "Recover",
                    "ResultPath": "$.error",
                }
            ],
        }
        doc = {
            "StartAt": "Work",
            "States": {"Work": task, "Recover": {"Type": "Succeed"}},
        }
        args = {
            "definition": json.dumps(doc),
            "stateName": "Work",
            "input": '{"id":7}',
            "mock": {"errorOutput": {"error": "Custom.Transient", "cause": "mocked"}},
            "inspectionLevel": "DEBUG",
        }
        result = test(**args)
        assert (
            result["status"] == "RETRIABLE"
            and result["inspectionData"]["errorDetails"]["retryBackoffIntervalSeconds"]
            == 3
        )
        result = test(**args, stateConfiguration={"retrierRetryCount": 1})
        assert result["status"] == "CAUGHT_ERROR" and result["nextState"] == "Recover"
        assert json.loads(result["output"]) == {
            "id": 7,
            "error": {"Error": "Custom.Transient", "Cause": "mocked"},
        }
        assert s.client.list_state_machines()["stateMachines"] == []

    def test_distributed_map_updates_limit_and_lists_durable_children(self):
        s = self.s
        processor = {
            "StartAt": "Wait",
            "States": {"Wait": {"Type": "Wait", "Seconds": 2, "End": True}},
        }
        machine = distributed_machine(s, processor, MaxConcurrencyPath="$.limit")
        parent = s.run(machine, data='{"items":[3,2,1],"limit":1}')

        def discover():
            return next(
                iter(s.client.list_map_runs(executionArn=parent)["mapRuns"]), None
            )

        listing = eventually(discover)
        self.assertEqual(listing["stateMachineArn"], machine + "/fanout")
        arn = listing["mapRunArn"]
        state = s.client.describe_map_run(mapRunArn=arn)
        assert state["maxConcurrency"] == 1 and state["executionCounts"]["pending"] == 2
        self.assertEqual(len(s.client.list_executions(mapRunArn=arn)["executions"]), 1)
        s.kill()
        s.start()
        s.client.update_map_run(mapRunArn=arn, maxConcurrency=3)
        eventually(
            lambda: s.client.describe_map_run(mapRunArn=arn)["executionCounts"][
                "running"
            ]
            == 3
        )
        root = s.finished(parent)
        assert root["status"] == "SUCCEEDED" and json.loads(root["output"]) == [3, 2, 1]
        children = s.client.list_executions(mapRunArn=arn, statusFilter="SUCCEEDED")[
            "executions"
        ]
        assert len(children) == 3
        for child in children:
            a = child["executionArn"]
            assert s.describe(a)["mapRunArn"] == arn
            assert s.history(a)[-1]["type"] == "ExecutionSucceeded"
        assert (
            s.client.describe_map_run(mapRunArn=arn)["executionCounts"]["succeeded"]
            == 3
        )
        assert "MapRunSucceeded" in {e["type"] for e in s.history(parent)}
        with self.assertRaises(ClientError):
            s.client.update_map_run(mapRunArn=arn, maxConcurrency=4)

    def test_distributed_map_redrive_preserves_succeeded_children(self):
        s = self.s
        processor = {
            "StartAt": "Choose",
            "States": {
                "Choose": {
                    "Type": "Choice",
                    "Choices": [
                        {"Variable": "$.ok", "BooleanEquals": True, "Next": "Good"}
                    ],
                    "Default": "Delay",
                },
                "Good": {"Type": "Succeed"},
                "Delay": {"Type": "Wait", "Seconds": 1, "Next": "Bad"},
                "Bad": {"Type": "Fail", "Error": "BadInput"},
            },
        }
        machine = distributed_machine(s, processor)
        parent = s.run(machine, data='{"items":[{"ok":true},{"ok":false}]}')
        assert s.finished(parent)["error"] == "States.ExceedToleratedFailureThreshold"
        arn = s.client.list_map_runs(executionArn=parent)["mapRuns"][0]["mapRunArn"]
        good = s.client.list_executions(mapRunArn=arn, statusFilter="SUCCEEDED")[
            "executions"
        ][0]["executionArn"]
        events = s.history(good)
        s.client.redrive_execution(executionArn=parent)
        assert s.finished(parent)["error"] == "States.ExceedToleratedFailureThreshold"
        assert s.client.describe_map_run(mapRunArn=arn)["redriveCount"] == 1
        assert s.history(good) == events
        assert (
            len(
                s.client.list_executions(mapRunArn=arn, redriveFilter="REDRIVEN")[
                    "executions"
                ]
            )
            == 1
        )

    def test_synchronous_express_success_failure_and_timeout(self):
        s = self.s

        def sync(name, states, **options):
            return s.client.create_state_machine(
                name=name,
                roleArn=ROLE,
                type="EXPRESS",
                definition=json.dumps(
                    {"StartAt": next(iter(states)), "States": states, **options}
                ),
            )["stateMachineArn"]

        machine = sync(
            "fast",
            {"Pass": {"Type": "Pass", "Parameters": {"ok.$": "$.id"}, "End": True}},
        )
        start = lambda: s.client.start_sync_execution(
            stateMachineArn=machine, name="repeat", input='{"id":42}'
        )
        first, second = start(), start()
        assert (
            first["executionArn"] != second["executionArn"]
            and ":express:fast:repeat:" in first["executionArn"]
        )
        assert first["status"] == "SUCCEEDED" and json.loads(first["output"]) == {
            "ok": 42
        }
        assert (
            s.client.describe_state_machine(stateMachineArn=machine)["type"]
            == "EXPRESS"
        )
        assert s.client.list_state_machines()["stateMachines"][0]["type"] == "EXPRESS"
        with self.assertRaises(s.client.exceptions.StateMachineTypeNotSupported):
            s.client.list_executions(stateMachineArn=machine)
        failure = sync(
            "fails", {"Fail": {"Type": "Fail", "Error": "OhNo", "Cause": "expected"}}
        )
        result = s.client.start_sync_execution(stateMachineArn=failure)
        assert result["status"] == "FAILED" and result["error"] == "OhNo"
        assert result["ResponseMetadata"]["HTTPStatusCode"] == 200
        delayed = sync(
            "times-out",
            {"Wait": {"Type": "Wait", "Seconds": 3, "End": True}},
            TimeoutSeconds=1,
        )
        result = s.client.start_sync_execution(stateMachineArn=delayed)
        assert result["status"] == "TIMED_OUT" and result["error"] == "States.Timeout"
        standard = s.create({"Done": {"Type": "Succeed"}})
        with self.assertRaises(s.client.exceptions.StateMachineTypeNotSupported):
            s.client.start_sync_execution(stateMachineArn=standard)
