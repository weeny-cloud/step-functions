"""Local-only live SDK harness. Each test owns its processes, ports and SQLite files."""

import json
import os
from pathlib import Path
import socket
import subprocess
import time
from urllib.request import urlopen

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[1]
REGION = "us-east-1"
ACCOUNT = "000000000000"
ROLE = f"arn:aws:iam::{ACCOUNT}:role/workflow"
ACCESS = "workflow-fixture"
SECRET = "local-fixture-secret"
BIN = Path(
    os.environ.get("WORKFLOW_BIN", ROOT / "target/debug/weeny-step-functions")
).resolve()


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def sdk(service, endpoint, key=ACCESS, secret=SECRET, **kwargs):
    return boto3.client(
        service,
        endpoint_url=endpoint,
        region_name=REGION,
        aws_access_key_id=key,
        aws_secret_access_key=secret,
        config=Config(
            retries={"total_max_attempts": 1},
            connect_timeout=2,
            read_timeout=8,
            max_pool_connections=48,
            parameter_validation=False,
            inject_host_prefix=False,
        ),
        **kwargs,
    )


def eventually(check, timeout=10):
    deadline = time.monotonic() + timeout
    while True:
        result = check()
        if result:
            return result
        if time.monotonic() >= deadline:
            raise AssertionError("timed out waiting for " + str(check))
        time.sleep(0.02)


class Server:
    def __init__(self, directory, queues=None, buses=None):
        self.directory = Path(directory)
        self.endpoint = f"http://127.0.0.1:{port()}"
        self.config = dict(
            region=REGION,
            account_id=ACCOUNT,
            role_arn=ROLE,
            access_key=ACCESS,
            secret_key=SECRET,
            listen=self.endpoint.split("//")[1],
            queues=queues or {},
            buses=buses or {},
        )
        self.client = sdk("stepfunctions", self.endpoint)
        self.process = None

    def start(self):
        config = self.directory / "config.json"
        config.write_text(json.dumps(self.config))
        with (self.directory / "server.log").open("a") as log:
            self.process = subprocess.Popen(
                [BIN, config, self.directory / "data"], stdout=log, stderr=log
            )

        def healthy():
            if self.process.poll() is not None:
                raise RuntimeError((self.directory / "server.log").read_text())
            try:
                with urlopen(self.endpoint + "/healthz", timeout=1) as response:
                    return response.status == 200
            except OSError:
                return False

        eventually(healthy)
        return self

    def kill(self):
        if self.process is not None:
            self.process.kill()
            self.process.wait()

    def create(self, states, name="machine"):
        return self.client.create_state_machine(
            name=name,
            roleArn=ROLE,
            definition=json.dumps({"StartAt": next(iter(states)), "States": states}),
        )["stateMachineArn"]

    def run(self, arn, name="run", data="{}"):
        return self.client.start_execution(stateMachineArn=arn, name=name, input=data)[
            "executionArn"
        ]

    def describe(self, arn):
        return self.client.describe_execution(executionArn=arn)

    def finished(self, arn, timeout=12):
        def terminal():
            run = self.describe(arn)
            return run if run["status"] != "RUNNING" else None

        return eventually(terminal, timeout)

    def history(self, arn):
        return self.client.get_execution_history(executionArn=arn)["events"]
