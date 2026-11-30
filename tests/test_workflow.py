import concurrent.futures
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path
from botocore.exceptions import ClientError
from support import ACCESS, BIN, SECRET, Server, eventually, sdk

SQS = "arn:aws:states:::sqs:sendMessage"
EVENTS = "arn:aws:states:::events:putEvents"


class Workflow(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.received = threading.Event()
        self.release = threading.Event()
        self.calls = []
        self.responses = []
        self.on_receive = None

        class Sink(BaseHTTPRequestHandler):
            def log_message(handler, *args):
                pass

            def do_POST(handler):
                self.calls.append(
                    json.loads(
                        handler.rfile.read(int(handler.headers["Content-Length"]))
                    )
                )
                if self.on_receive:
                    self.on_receive()
                status, obj, pause = self.responses.pop(0)
                self.received.set()
                if pause:
                    self.release.wait(5)
                handler.send_response(status)
                handler.end_headers()
                try:
                    handler.wfile.write(json.dumps(obj).encode())
                except OSError:
                    pass

        sink = ThreadingHTTPServer(("127.0.0.1", 0), Sink)
        threading.Thread(target=sink.serve_forever, daemon=True).start()
        self.addCleanup(sink.server_close)
        self.addCleanup(sink.shutdown)
        self.addCleanup(self.release.set)
        endpoint = f"http://127.0.0.1:{sink.server_port}"
        self.binding = dict(
            endpoint=endpoint, access_key="destination", secret_key="test-secret"
        )
        self.server = Server(
            tmp.name, {"receipt": self.binding}, {"default": self.binding}
        ).start()
        self.addCleanup(self.server.kill)
        self.task = dict(
            Type="Task",
            Resource=SQS,
            Parameters={"QueueUrl": "receipt", "MessageBody.$": "$.id"},
            End=True,
        )

    def test_restart_while_waiting_and_competing_named_starts(self):
        s = self.server
        machine = s.create(
            {
                "sleep": {"Type": "Wait", "Seconds": 2, "Next": "choose"},
                "choose": {
                    "Type": "Choice",
                    "Choices": [
                        {"Variable": "$.go", "BooleanEquals": True, "Next": "pass"}
                    ],
                    "Default": "fail",
                },
                "pass": {
                    "Type": "Pass",
                    "Parameters": {"ok.$": "$.go"},
                    "Next": "done",
                },
                "done": {"Type": "Succeed"},
                "fail": {"Type": "Fail"},
            }
        )
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            arns = list(
                pool.map(lambda _: s.run(machine, data='{"go":true}'), range(16))
            )
        self.assertEqual(len(set(arns)), 1)
        a = arns[0]
        eventually(lambda: any(e["type"] == "WaitStateEntered" for e in s.history(a)))

        def deadline():
            with closing(
                sqlite3.connect(Path(s.directory) / "data/workflow.sqlite")
            ) as db:
                return db.execute("select due from runs where arn=?", (a,)).fetchone()[
                    0
                ]

        due = deadline()
        s.kill()
        s.start()
        self.assertEqual(due, deadline())
        self.assertEqual(json.loads(s.finished(a)["output"]), {"ok": True})
        self.assertEqual([e["type"] for e in s.history(a)].count("WaitStateEntered"), 1)
        self.assertGreaterEqual(s.describe(a)["stopDate"].timestamp() * 1000 + 1, due)

    def test_crash_after_acceptance_explicit_retry_and_persisted_backoff(self):
        s = self.server
        self.responses = [
            (200, {"MessageId": "first"}, True),
            (200, {"MessageId": "second"}, False),
        ]
        self.task["Retry"] = [
            {
                "ErrorEquals": ["Weeny.AmbiguousTask"],
                "IntervalSeconds": 2,
                "MaxAttempts": 1,
            }
        ]
        a = s.run(s.create({"send": self.task}), data='{"id":"order-17"}')
        self.assertTrue(self.received.wait(4))
        s.kill()
        self.release.set()
        s.start()
        eventually(lambda: any(e["type"] == "TaskFailed" for e in s.history(a)))
        s.kill()
        s.start()
        self.assertEqual(json.loads(s.finished(a)["output"])["MessageId"], "second")
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.calls[0]["MessageBody"], self.calls[1]["MessageBody"])
        failed = [e for e in s.history(a) if e["type"] == "TaskFailed"]
        self.assertEqual(
            [e["taskFailedEventDetails"]["error"] for e in failed],
            ["Weeny.AmbiguousTask"],
        )

    def test_dispatch_and_local_history_visible_at_external_acceptance(self):
        s = self.server
        snapshots = []

        def observe():
            with closing(sqlite3.connect(s.directory / "data/workflow.sqlite")) as db:
                phase, last, event = db.execute("""
                    SELECT phase, json_extract(snapshot,'$.last'), event FROM runs
                    JOIN history USING(arn) ORDER BY id DESC LIMIT 1
                """).fetchone()
            snapshots.append((phase, last, json.loads(event)["type"]))

        self.on_receive = observe
        self.responses = [(200, {"MessageId": "ok"}, False)]
        machine = s.create(
            {"local": {"Type": "Pass", "Next": "send"}, "send": self.task}
        )
        a = s.run(machine, data='{"id":"durable-claim"}')
        self.assertEqual(s.finished(a)["status"], "SUCCEEDED")
        started = next(e for e in s.history(a) if e["type"] == "TaskStarted")
        self.assertEqual(snapshots, [("inflight", started["id"], "TaskStarted")])

    def test_local_loop_yields_to_other_runs_and_stop(self):
        s = self.server
        loop = s.create(
            {
                "choose": {
                    "Type": "Choice",
                    "Choices": [
                        {"Variable": "$.stop", "IsPresent": True, "Next": "done"}
                    ],
                    "Default": "spin",
                },
                "spin": {"Type": "Pass", "Next": "choose"},
                "done": {"Type": "Succeed"},
            },
            "loop",
        )
        once = s.create({"done": {"Type": "Succeed"}}, "once")
        a = s.run(loop)
        eventually(lambda: len(s.history(a)) >= 17)
        self.assertEqual(s.finished(s.run(once))["status"], "SUCCEEDED")
        s.client.stop_execution(executionArn=a)
        self.assertEqual(s.describe(a)["status"], "ABORTED")

    def test_stop_fences_inflight_result(self):
        s = self.server
        self.responses = [(200, {"MessageId": "accepted"}, True)]
        a = s.run(s.create({"task": self.task}), data='{"id":"job"}')
        self.assertTrue(self.received.wait(4))
        stopped = s.client.stop_execution(
            executionArn=a, error="Operator", cause="cancel"
        )
        self.release.set()
        time.sleep(0.1)
        s.kill()
        s.start()
        self.assertEqual(s.describe(a)["status"], "ABORTED")
        self.assertEqual(s.history(a)[-1]["type"], "ExecutionAborted")
        self.assertEqual(
            s.client.stop_execution(executionArn=a)["stopDate"], stopped["stopDate"]
        )
        self.assertEqual(len(self.calls), 1)

    def test_partial_event_failure_catch_and_no_unbound_call(self):
        s = self.server
        self.responses = [
            (200, {"FailedEntryCount": 1, "Entries": [{"ErrorCode": "Failure"}]}, False)
        ]
        event = dict(
            Type="Task",
            Resource=EVENTS,
            Parameters={
                "Entries": [
                    {"Source": "demo", "DetailType": "order", "Detail": {"order": 7}}
                ]
            },
            End=True,
            Catch=[
                {
                    "ErrorEquals": ["EventBridge.FailedEntry"],
                    "ResultPath": "$.failure",
                    "Next": "done",
                }
            ],
        )
        a = s.run(s.create({"publish": event, "done": {"Type": "Succeed"}}))
        self.assertEqual(
            json.loads(s.finished(a)["output"])["failure"]["Error"],
            "EventBridge.FailedEntry",
        )
        self.assertEqual(self.calls[0]["Entries"][0]["Resources"][0], a)
        self.task["Parameters"]["QueueUrl"] = "unbound"
        a = s.run(s.create({"send": self.task}, "unbound"), data='{"id":1}')
        self.assertEqual(s.finished(a)["error"], "Weeny.BindingError")
        self.assertEqual(len(self.calls), 1)

    def test_runtime_error_is_terminal_and_paging_is_bound(self):
        s = self.server
        self.task["Catch"] = [{"ErrorEquals": ["States.ALL"], "Next": "done"}]
        a = s.run(s.create({"send": self.task, "done": {"Type": "Succeed"}}))
        self.assertEqual(s.finished(a)["error"], "States.Runtime")
        first = s.client.get_execution_history(
            executionArn=a, maxResults=1, includeExecutionData=False
        )
        self.assertNotIn("input", first["events"][0]["executionStartedEventDetails"])
        with self.assertRaises(ClientError) as ctx:
            s.client.get_execution_history(executionArn=a, nextToken=first["nextToken"])
        self.assertEqual(ctx.exception.response["Error"]["Code"], "InvalidToken")
        page = s.client.get_execution_history(
            executionArn=a, includeExecutionData=False, nextToken=first["nextToken"]
        )
        self.assertEqual(page["events"][0]["id"], 2)
        with self.assertRaises(ClientError):
            sdk(
                "stepfunctions", s.endpoint, ACCESS, SECRET + "wrong"
            ).describe_execution(executionArn=a)
        p = subprocess.run(
            [BIN, s.directory / "config.json", s.directory / "data"],
            capture_output=True,
        )
        self.assertNotEqual(p.returncode, 0)
        self.assertIn(b"owns the data directory", p.stderr)

    def test_definition_errors_and_fail_state(self):
        s = self.server
        for bad in [
            {"Type": "Map", "End": True},
            {"Type": "Wait", "Next": "missing", "Seconds": 0},
            {"Type": "Pass", "End": True, "Parameters": {"x.$": "States.NoSuchFunction()"}},
        ]:
            with self.assertRaises(ClientError) as ctx:
                s.create({"bad": bad})
            self.assertEqual(
                ctx.exception.response["Error"]["Code"], "InvalidDefinition"
            )
        a = s.run(
            s.create(
                {"no": {"Type": "Fail", "Error": "Declined", "Cause": "bad order"}}
            )
        )
        self.assertEqual(s.finished(a)["cause"], "bad order")

    def test_recovery_without_retry_preserves_ambiguity(self):
        s = self.server
        self.responses = [(200, {"MessageId": "already-accepted"}, True)]
        arn = s.run(s.create({"send": self.task}), data='{"id":"job"}')
        self.assertTrue(self.received.wait(3))
        s.kill()
        self.release.set()
        s.start()
        self.assertEqual(s.finished(arn)["error"], "Weeny.AmbiguousTask")
        self.assertEqual(len(self.calls), 1)

    def test_data_quota_match_and_history_byte_paging(self):
        s = self.server
        body = json.dumps({"id": "x" * 140000})
        task = dict(
            self.task,
            Parameters={
                "QueueUrl": "receipt",
                "MessageBody": {"first.$": "$.id", "second.$": "$.id"},
            },
        )
        for i, (handler, status) in enumerate(
            [("States.ALL", "FAILED"), ("States.DataLimitExceeded", "SUCCEEDED")]
        ):
            task["Catch"] = [{"ErrorEquals": [handler], "Next": "done"}]
            arn = s.run(
                s.create({"send": task, "done": {"Type": "Succeed"}}, f"quota-{i}"),
                data=body,
            )
            self.assertEqual(s.finished(arn)["status"], status)
        self.assertFalse(self.calls)
        graph = {f"pass{i}": {"Type": "Pass", "Next": f"pass{i + 1}"} for i in range(5)}
        graph["pass5"] = {"Type": "Pass", "End": True}
        a = s.run(s.create(graph, "pages"), data=body)
        self.assertEqual(s.finished(a)["status"], "SUCCEEDED")
        page = s.client.get_execution_history(executionArn=a, maxResults=1000)
        self.assertIn("nextToken", page)
        ids = [e["id"] for e in page["events"]]
        while "nextToken" in page:
            page = s.client.get_execution_history(
                executionArn=a, maxResults=1000, nextToken=page["nextToken"]
            )
            ids.extend(e["id"] for e in page["events"])
        self.assertEqual(ids, list(range(1, 15)))

    def test_nested_output_fails_only_its_execution(self):
        s = self.server
        definition = {
            "wrap": {"Type": "Pass", "Parameters": {"outer.$": "$"}, "Next": "done"},
            "done": {"Type": "Succeed"},
        }
        nesting = 127
        payload = "[" * nesting + "0" + "]" * nesting
        machine = s.create(definition)
        a = s.run(machine, "deep", payload)
        self.assertEqual(s.finished(a)["error"], "States.Runtime")
        self.assertEqual(s.finished(s.run(machine, "ordinary"))["status"], "SUCCEEDED")

    def test_explicit_retry_after_oversized_connector_result(self):
        s = self.server
        self.responses = [
            (200, {"MessageId": "first", "large": "x" * 262144}, False),
            (200, {"MessageId": "second"}, False),
        ]
        self.task["Retry"] = [
            {
                "ErrorEquals": ["States.DataLimitExceeded"],
                "MaxAttempts": 1,
                "IntervalSeconds": 1,
            }
        ]
        arn = s.run(s.create({"send": self.task}), data='{"id":"same-business-id"}')
        self.assertEqual(json.loads(s.finished(arn)["output"])["MessageId"], "second")
        self.assertEqual(
            [c["MessageBody"] for c in self.calls], ["same-business-id"] * 2
        )
        errors = [
            e["taskFailedEventDetails"]["error"]
            for e in s.history(arn)
            if e["type"] == "TaskFailed"
        ]
        self.assertEqual(errors, ["States.DataLimitExceeded"])

    def test_result_path_conflict_has_named_asl_error(self):
        s = self.server
        arn = s.run(
            s.create(
                {
                    "inject": {
                        "Type": "Pass",
                        "Result": 1,
                        "ResultPath": "$.score",
                        "End": True,
                    }
                }
            ),
            data='"scalar"',
        )
        self.assertEqual(s.finished(arn)["error"], "States.ReferencePathConflict")

    def test_durable_deadline_and_history_boundary(self):
        s = self.server
        machine = s.create({"wait": {"Type": "Wait", "Seconds": 99999999, "End": True}})
        arns = [s.run(machine, name) for name in ("deadline", "fits", "full")]
        for arn in arns:
            eventually(
                lambda: any(e["type"] == "WaitStateEntered" for e in s.history(arn))
            )
        s.kill()
        # Seed the clock and counters immediately before their production boundaries.
        with closing(sqlite3.connect(s.directory / "data/workflow.sqlite")) as db:
            for arn, count in zip(arns, [2, 24998, 24999]):
                row = db.execute(
                    "SELECT snapshot,due FROM runs WHERE arn=?", (arn,)
                ).fetchone()
                run = json.loads(row[0])
                self.assertEqual(row[1], run["start"] + 365 * 86400000)
                if arn == arns[0]:
                    run["start"] -= 366 * 86400000
                run.update(last=count, due=0)
                db.execute(
                    "UPDATE runs SET snapshot=?,due=0 WHERE arn=?",
                    (json.dumps(run), arn),
                )
            db.commit()
        s.start()
        self.assertEqual(s.finished(arns[0])["status"], "TIMED_OUT")
        self.assertEqual(s.history(arns[0])[-1]["type"], "ExecutionTimedOut")
        self.assertEqual(s.finished(arns[1])["status"], "SUCCEEDED")
        self.assertEqual(s.history(arns[1])[-1]["id"], 25000)
        self.assertEqual(s.finished(arns[2])["error"], "States.HistoryLimitExceeded")


if __name__ == "__main__":
    unittest.main()
