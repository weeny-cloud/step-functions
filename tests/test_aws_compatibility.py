"""Signed regressions for compatibility fixes found by the public AWS suite."""

import json
import sqlite3
from contextlib import closing
from tempfile import TemporaryDirectory
import unittest

from support import ROLE, Server, eventually


class Compatibility(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.server = Server(directory.name).start()
        self.addCleanup(self.server.kill)

    def test_deleting_machine_is_describable_until_active_run_closes(self):
        server = self.server
        client = server.client
        machine = server.create({"Hold": {"Type": "Wait", "Seconds": 60, "End": True}})
        execution = server.run(machine)
        client.delete_state_machine(stateMachineArn=machine)
        self.assertEqual(client.describe_state_machine(stateMachineArn=machine)["status"], "DELETING")
        with self.assertRaises(client.exceptions.StateMachineDeleting):
            server.run(machine, "new")
        self.assertEqual(server.describe(execution)["status"], "RUNNING")

        server.kill()
        server.start()
        self.assertEqual(client.describe_state_machine(stateMachineArn=machine)["status"], "DELETING")
        client.stop_execution(executionArn=execution)
        with self.assertRaises(client.exceptions.StateMachineDoesNotExist):
            client.describe_state_machine(stateMachineArn=machine)
        recreated = server.create({"Done": {"Type": "Succeed"}}, "machine")
        self.assertEqual(server.finished(server.run(recreated, "later"))["status"], "SUCCEEDED")

    def test_activity_heartbeat_selects_timeout_catcher_and_retires_token(self):
        server = self.server
        client = server.client
        activity = client.create_activity(name="worker")["activityArn"]
        machine = server.create(
            {
                "Work": {
                    "Type": "Task",
                    "Resource": activity,
                    "HeartbeatSeconds": 1,
                    "TimeoutSeconds": 10,
                    "Catch": [{"ErrorEquals": ["States.Timeout"], "ResultPath": "$.failure", "Next": "Done"}],
                    "End": True,
                },
                "Done": {"Type": "Succeed"},
            }
        )
        execution = server.run(machine, data='{"original": 3}')
        task = client.get_activity_task(activityArn=activity)
        result = json.loads(server.finished(execution)["output"])
        self.assertEqual(result, {"original": 3, "failure": {"Error": "States.Timeout", "Cause": ""}})

        server.kill()
        server.start()
        with self.assertRaises(client.exceptions.TaskTimedOut):
            client.send_task_success(taskToken=task["taskToken"], output="{}")

    def test_redrive_renews_timed_out_execution_and_preserves_successful_steps(self):
        server, client = self.server, self.server.client
        activity = client.create_activity(name="timed-worker")["activityArn"]
        definition = {"StartAt": "Before", "TimeoutSeconds": 2, "States": {
            "Before": {"Type": "Pass", "Next": "Work"},
            "Work": {"Type": "Task", "Resource": activity, "End": True},
        }}
        machine = client.create_state_machine(name="timed", roleArn=ROLE, definition=json.dumps(definition))["stateMachineArn"]
        execution = server.run(machine)
        old_task = client.get_activity_task(activityArn=activity)
        first = server.finished(execution)
        self.assertEqual((first["status"], first["redriveStatus"]), ("TIMED_OUT", "REDRIVABLE"))
        with self.assertRaises(client.exceptions.TaskTimedOut):
            client.send_task_success(taskToken=old_task["taskToken"], output="{}")
        server.kill()
        server.start()
        first_retry = client.redrive_execution(executionArn=execution, clientToken="first")
        self.assertEqual(client.redrive_execution(executionArn=execution, clientToken="first")["redriveDate"], first_retry["redriveDate"])
        second = server.finished(execution)
        self.assertEqual((second["status"], second["redriveCount"]), ("TIMED_OUT", 1))
        second_retry = client.redrive_execution(executionArn=execution)
        new_task = client.get_activity_task(activityArn=activity)
        self.assertNotEqual(new_task["taskToken"], old_task["taskToken"])
        client.send_task_success(taskToken=new_task["taskToken"], output='{"resumed":true}')
        done = server.finished(execution)
        self.assertEqual((done["status"], done["redriveCount"], done["startDate"]), ("SUCCEEDED", 2, first["startDate"]))
        history = server.history(execution)
        types = [event["type"] for event in history]
        self.assertEqual(types.count("PassStateEntered"), 1)
        self.assertEqual(types.count("ActivityScheduled"), 3)
        self.assertEqual(types.count("ExecutionTimedOut"), 2)
        self.assertEqual([e["timestamp"] for e in history if e["type"] == "ExecutionRedriven"],
                         [first_retry["redriveDate"], second_retry["redriveDate"]])

    def test_recreated_machine_hides_legacy_executions_and_reuses_names(self):
        server, client = self.server, self.server.client
        definition = {"Task": {"Type": "Fail", "Error": "Original"}}
        machine = server.create(definition, "reused")
        first = server.run(machine, "same")
        second = server.run(machine, "other")
        for execution in (first, second):
            self.assertEqual(server.finished(execution)["status"], "FAILED")
        client.redrive_execution(executionArn=first, clientToken="old-token")
        self.assertEqual(server.finished(first)["redriveCount"], 1)
        server.kill()
        with closing(sqlite3.connect(server.directory / "data/workflow.sqlite")) as connection, connection:
            connection.execute("UPDATE runs SET snapshot=json_remove(snapshot,'$.machine_created')")
        server.start()
        self.assertEqual(len(client.list_executions(stateMachineArn=machine)["executions"]), 2)
        client.delete_state_machine(stateMachineArn=machine)
        with self.assertRaises(client.exceptions.ExecutionNotRedrivable):
            client.redrive_execution(executionArn=second)
        self.assertEqual(server.create({"Task": {"Type": "Succeed"}}, "reused"), machine)
        server.kill()
        server.start()
        self.assertEqual(client.list_executions(stateMachineArn=machine)["executions"], [])
        for operation in (client.describe_execution, client.describe_state_machine_for_execution, client.get_execution_history):
            with self.assertRaises(client.exceptions.ExecutionDoesNotExist):
                operation(executionArn=first)
        self.assertEqual(server.run(machine, "same"), first)
        self.assertEqual(server.finished(first)["redriveCount"], 0)
        self.assertEqual([e["name"] for e in client.list_executions(stateMachineArn=machine)["executions"]], ["same"])
        self.assertEqual([e["id"] for e in server.history(first)], [1, 2, 3, 4])

    def test_retry_inspection_truncates_fractional_backoff_before_scheduling(self):
        state = {"Type": "Task", "Resource": "arn:aws:states:::sqs:sendMessage", "End": True,
                 "Retry": [{"ErrorEquals": ["Custom.Error"], "IntervalSeconds": 5,
                            "BackoffRate": 1.5, "MaxDelaySeconds": 10}]}
        for prior_attempts, expected in enumerate((5, 7, 10)):
            with self.subTest(prior_attempts=prior_attempts):
                result = self.server.client.test_state(
                    definition=json.dumps(state), input="{}", inspectionLevel="DEBUG",
                    mock={"errorOutput": {"error": "Custom.Error", "cause": "retry"}},
                    stateConfiguration={"retrierRetryCount": prior_attempts},
                )
                self.assertEqual(result["status"], "RETRIABLE")
                self.assertEqual(result["inspectionData"]["errorDetails"]["retryBackoffIntervalSeconds"], expected)

    def test_jsonata_assignments_survive_restart_and_use_entry_values(self):
        server = self.server
        client = server.client
        definition = {
            "QueryLanguage": "JSONata",
            "StartAt": "Assign",
            "States": {
                "Assign": {
                    "Type": "Pass",
                    "Assign": {
                        "amount": "{% $states.input.amount * 3 %}",
                        "reference": "{% $uuid() %}",
                    },
                    "Next": "Wait",
                },
                "Wait": {"Type": "Wait", "Seconds": 2, "Next": "Finish"},
                "Finish": {
                    "Type": "Succeed",
                    "Output": {
                        "total": "{% $amount %}",
                        "reference": "{% $reference %}",
                        "items": "{% $partition($range(1, 4, 1), 2) %}",
                    },
                },
            },
        }
        machine = client.create_state_machine(
            name="jsonata", definition=json.dumps(definition), roleArn=ROLE
        )["stateMachineArn"]
        execution = server.run(machine, data='{"amount": 14}')
        eventually(lambda: any(e["type"] == "WaitStateEntered" for e in server.history(execution)))
        server.kill()
        server.start()
        result = json.loads(server.finished(execution)["output"])
        self.assertEqual(result["total"], 42)
        self.assertEqual(result["items"], [[1, 2], [3, 4]])
        self.assertRegex(result["reference"], r"^[0-9a-f-]{36}$")

    def test_jsonata_choice_uses_only_the_selected_output(self):
        server = self.server
        client = server.client
        choice = {
            "Type": "Choice",
            "QueryLanguage": "JSONata",
            "Choices": [{"Condition": "{% $states.input.matched %}", "Next": "Done"}],
            "Default": "Done",
            "Output": {"route": "default"},
        }
        machine = server.create({"Route": choice, "Done": {"Type": "Succeed"}})
        for matched in (True, False):
            with self.subTest(matched=matched):
                payload = {"matched": matched}
                expected = payload if matched else {"route": "default"}
                actual = server.finished(server.run(machine, f"route-{matched}", json.dumps(payload)))
                self.assertEqual(json.loads(actual["output"]), expected)
                tested = client.test_state(definition=json.dumps(choice), input=json.dumps(payload))
                self.assertEqual(json.loads(tested["output"]), expected)

        literal = dict(choice, Choices=[
            {"Condition": False, "Next": "Ignored"},
            {"Condition": True, "Next": "Done"},
        ])
        machine = server.create({
            "Route": literal,
            "Ignored": {"Type": "Fail"},
            "Done": {"Type": "Succeed"},
        }, "literal-choice")
        actual = server.finished(server.run(machine, data='{"matched":true}'))
        self.assertEqual(json.loads(actual["output"]), {"matched": True})
        tested = client.test_state(definition=json.dumps(literal), input='{"matched":true}')
        self.assertEqual(tested["nextState"], "Done")

    def test_test_state_evaluates_jsonata_fail_and_catch(self):
        client = self.server.client
        fail = {
            "Type": "Fail", "QueryLanguage": "JSONata",
            "Error": "{% $states.input.code %}", "Cause": "{% $states.input.cause %}",
        }
        response = client.test_state(definition=json.dumps(fail), input='{"code":"ReceiptFailed","cause":"skipped"}')
        self.assertEqual((response["status"], response["error"], response["cause"]),
                         ("FAILED", "ReceiptFailed", "skipped"))

        task = {
            "Type": "Task", "QueryLanguage": "JSONata",
            "Resource": "arn:aws:states:::sqs:sendMessage", "End": True,
            "Catch": [{"ErrorEquals": ["ReceiptError"], "Next": "Recover",
                       "Output": {"code": "{% $states.errorOutput.Error %}", "id": "{% $states.input.id %}"}}],
        }
        response = client.test_state(
            definition=json.dumps(task), input='{"id":7}',
            mock={"errorOutput": {"error": "ReceiptError", "cause": "missing"}},
        )
        self.assertEqual((response["status"], response["nextState"]), ("CAUGHT_ERROR", "Recover"))
        self.assertEqual(json.loads(response["output"]), {"code": "ReceiptError", "id": 7})

    def test_tag_updates_are_atomic_and_resource_deletion_clears_tags(self):
        server = self.server
        client = server.client
        machine = client.create_state_machine(
            name="tagged",
            roleArn=ROLE,
            definition='{"StartAt":"Done","States":{"Done":{"Type":"Succeed"}}}',
            tags=[{"key": f"k{i}", "value": "original"} for i in range(50)],
        )["stateMachineArn"]
        with self.assertRaises(client.exceptions.TooManyTags):
            client.tag_resource(resourceArn=machine, tags=[
                {"key": "k0", "value": "changed"},
                {"key": "excess", "value": "would-exceed-quota"},
            ])
        server.kill()
        server.start()
        result = {tag["key"]: tag["value"] for tag in client.list_tags_for_resource(resourceArn=machine)["tags"]}
        self.assertEqual(result, {f"k{i}": "original" for i in range(50)})
        client.delete_state_machine(stateMachineArn=machine)
        self.assertEqual(client.list_tags_for_resource(resourceArn=machine)["tags"], [])
