from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

from botocore.exceptions import ClientError

from support import BIN, Server, eventually, port

TOKEN = "fixture-cluster-token-000000000000000000000"
SQS = "arn:aws:states:::sqs:sendMessage"
IMAGE = os.getenv("WORKFLOW_CLUSTER_IMAGE")


def docker(*args):
    completed = subprocess.run(["docker", *args], capture_output=True, text=True)
    if completed.returncode:
        raise RuntimeError(completed.stderr or completed.stdout)
    return completed.stdout.strip()


class Node(Server):
    def __init__(
        self, tmp, voter, bindings, network=None, *, buses=None, snapshot_interval=8
    ):
        self.directory = tmp / str(voter)
        self.directory.mkdir()
        super().__init__(self.directory, queues=bindings, buses=buses)
        self.admin = f"http://127.0.0.1:{port()}"
        self.config["cluster"] = {
            "node_id": voter,
            "token": TOKEN,
            "snapshot_interval": snapshot_interval,
            "peer_listen": self.admin.removeprefix("http://"),
        }
        self.network = network
        self.peer = self.admin if network is None else f"http://voter-{voter}:8621"
        self.voter = voter
        self.container = None

    def start(self):
        if self.network is None:
            return super().start()
        config = dict(
            self.config,
            listen="0.0.0.0:8620",
            cluster=dict(self.config["cluster"], peer_listen="0.0.0.0:8621"),
        )
        (self.directory / "config.json").write_text(json.dumps(config))
        self.container = docker(
            "run",
            "--rm",
            "--detach",
            "--network",
            self.network,
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            "--network-alias",
            f"voter-{self.voter}",
            "--add-host",
            "host.docker.internal:host-gateway",
            "--publish",
            f"{self.endpoint.removeprefix('http://')}:8620",
            "--publish",
            f"{self.admin.removeprefix('http://')}:8621",
            "--mount",
            f"type=bind,src={self.directory},dst=/state",
            "--mount",
            f"type=bind,src={BIN},dst=/service,readonly",
            IMAGE,
            "/service",
            "/state/config.json",
            "/state/data",
        )
        eventually(lambda: self.http(self.endpoint, "/healthz")[0] == 200)
        return self

    def kill(self):
        if self.network is None:
            super().kill()
        elif self.container:
            docker("kill", self.container)
            self.container = None

    def http(self, address, path, body=None, token=TOKEN):
        headers = {"Authorization": f"Bearer {token}"}
        if body is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(body).encode()
        req = Request(address + path, headers=headers, data=body)
        try:
            with urlopen(req, timeout=7) as res:
                return res.status, res.read()
        except HTTPError as error:
            return error.code, error.read()
        except OSError:
            return 0, b""

    def status(self):
        return json.loads(self.http(self.admin, "/cluster/status")[1])

    def ready(self):
        return self.http(self.endpoint, "/readyz")[0] == 200


class Cluster(unittest.TestCase):
    def test_quorum_failover_ambiguous_dispatch_and_snapshot_replacement(self):
        with TemporaryDirectory() as directory, ExitStack() as stack:
            tmp = Path(directory)
            started = threading.Event()
            release = threading.Event()
            accepted = []

            class Sink(BaseHTTPRequestHandler):
                def do_POST(self):
                    accepted.append(
                        json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                    )
                    started.set()
                    release.wait(15)
                    try:
                        self.send_response(200)
                        self.end_headers()
                        self.wfile.write(b'{"MessageId":"accepted"}')
                    except OSError:
                        pass

                def log_message(self, *_):
                    pass

            sink = ThreadingHTTPServer(("0.0.0.0" if IMAGE else "127.0.0.1", 0), Sink)
            threading.Thread(target=sink.serve_forever, daemon=True).start()
            stack.callback(sink.server_close)
            stack.callback(sink.shutdown)
            stack.callback(release.set)
            net = None
            if IMAGE:
                net = "workflow-test-" + uuid4().hex[:12]
                subnet = os.getenv("WORKFLOW_CLUSTER_SUBNET")
                docker(
                    "network",
                    "create",
                    *([] if not subnet else ["--subnet", subnet]),
                    net,
                )
                stack.callback(docker, "network", "rm", net)
            host = "host.docker.internal" if IMAGE else "127.0.0.1"
            bindings = {
                "receipt": {
                    "endpoint": f"http://{host}:{sink.server_port}",
                    "access_key": "sink",
                    "secret_key": "fixture",
                }
            }

            def new(voter):
                node = Node(tmp, voter, bindings, net).start()
                stack.callback(node.kill)
                return node

            nodes = [new(voter) for voter in (1, 2, 3)]
            first = nodes[0]
            self.assertEqual(
                first.http(first.admin, "/cluster/status", token="wrong")[0], 401
            )
            self.assertEqual(
                first.http(
                    first.admin, "/cluster/initialize", {n.voter: n.peer for n in nodes}
                )[0],
                204,
            )
            live = list(nodes)

            def leader():
                return next((n for n in live if n.ready()), None)

            initial = eventually(leader, timeout=15)
            waiting = initial.create(
                {"pause": {"Type": "Wait", "Seconds": 4, "End": True}}, "waiting"
            )
            w = initial.run(waiting, "wait-through-failover")
            eventually(
                lambda: any(x["type"] == "WaitStateEntered" for x in initial.history(w))
            )
            activity = initial.client.create_activity(name="failover-worker")[
                "activityArn"
            ]
            local = initial.create(
                {
                    "work": {
                        "Type": "Task",
                        "Resource": activity,
                        "TimeoutSeconds": 15,
                        "End": True,
                    }
                },
                "activity",
            )
            claimed = initial.run(local, "claimed-before-failover", data='{"job":7}')
            task = initial.client.get_activity_task(
                activityArn=activity, workerName="first-leader"
            )
            assert json.loads(task["input"]) == {"job": 7}
            external = initial.create(
                {
                    "send": {
                        "Type": "Task",
                        "Resource": SQS,
                        "Parameters": {"QueueUrl": "receipt", "MessageBody": "one"},
                        "End": True,
                    }
                },
                "external",
            )
            e = initial.run(external, "ambiguous")
            self.assertTrue(started.wait(5))
            initial.kill()
            live.remove(initial)
            elected = eventually(leader, timeout=15)
            self.assertNotEqual(elected.voter, initial.voter)
            elected.client.send_task_heartbeat(taskToken=task["taskToken"])
            elected.client.send_task_success(
                taskToken=task["taskToken"], output='{"done":7}'
            )
            assert json.loads(elected.finished(claimed)["output"]) == {"done": 7}
            release.set()
            self.assertEqual(elected.finished(w)["status"], "SUCCEEDED")
            failure = elected.finished(e)
            self.assertEqual(
                (failure["status"], failure["error"]), ("FAILED", "Weeny.AmbiguousTask")
            )
            self.assertEqual(len(accepted), 1)
            self.assertEqual(
                sum(h["type"] == "WaitStateEntered" for h in elected.history(w)), 1
            )

            mapped = elected.create(
                {
                    "map": {
                        "Type": "Map",
                        "Label": "replicated",
                        "End": True,
                        "ItemProcessor": {
                            "ProcessorConfig": {
                                "Mode": "DISTRIBUTED",
                                "ExecutionType": "STANDARD",
                            },
                            "StartAt": "done",
                            "States": {"done": {"Type": "Pass", "End": True}},
                        },
                    }
                },
                "map",
            )
            parent = elected.run(mapped, "archived-map", data="[1,2]")
            assert json.loads(elected.finished(parent)["output"]) == [1, 2]
            map_id = elected.client.list_map_runs(executionArn=parent)["mapRuns"][0][
                "mapRunArn"
            ]

            done = elected.create({"done": {"Type": "Succeed"}}, "post-failover")
            elected.client.tag_resource(resourceArn=done, tags=[{"key": "replicated", "value": "yes"}])
            for i in range(12):
                self.assertEqual(
                    elected.finished(elected.run(done, f"snapshot-{i}"))["status"],
                    "SUCCEEDED",
                )
            eventually(lambda: elected.status()["snapshot"])
            new_node = new(4)
            status, body = elected.http(
                elected.admin,
                "/cluster/replace",
                {"failed": initial.voter, "new_id": 4, "address": new_node.peer},
            )
            self.assertEqual(status, 204, body)
            live.append(new_node)
            eventually(lambda: new_node.status()["snapshot"])
            followers = [n for n in live if n != elected]
            # Kill a second leader and force the replacement to join the majority.
            elected.kill()
            live.remove(elected)
            current = eventually(leader, timeout=15)
            self.assertEqual(current.describe(w)["status"], "SUCCEEDED")
            self.assertEqual(
                current.client.list_tags_for_resource(resourceArn=done)["tags"],
                [{"key": "replicated", "value": "yes"}],
            )
            self.assertEqual(
                len(current.client.list_executions(stateMachineArn=done)["executions"]),
                12,
            )

            assert (
                current.client.describe_map_run(mapRunArn=map_id)["executionCounts"][
                    "succeeded"
                ]
                == 2
            )
            assert (
                len(current.client.list_executions(mapRunArn=map_id)["executions"]) == 2
            )

            minority = next(n for n in followers if n != current)
            minority.kill()
            live.remove(minority)
            with self.assertRaises(ClientError) as no_quorum:
                current.run(done, "must-not-ack")
            self.assertEqual(
                no_quorum.exception.response["ResponseMetadata"]["HTTPStatusCode"], 503
            )
            self.assertFalse(current.ready())
            self.assertEqual(current.http(current.endpoint, "/healthz")[0], 200)
