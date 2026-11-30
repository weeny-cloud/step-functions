"""Signed regressions for compatibility fixes found by the public AWS suite."""

import json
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
