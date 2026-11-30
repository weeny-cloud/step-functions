"""Replay the new operation families using pinned AWS wire cases."""

from datetime import datetime
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
import unittest
from uuid import uuid4

from botocore import xform_name
from botocore.exceptions import ClientError

from compare import render
from support import ACCOUNT, REGION, ROLE, Server, eventually


FIXTURES = Path(__file__).with_name("fixtures") / "remaining"
TIMESTAMPS = {"startDate", "stopDate", "creationDate", "updateDate"}


def read_path(response, path):
    for field, index in re.findall(r"(\w+)|\[(\d+)\]", path[2:]):
        response = response[field] if field else response[int(index)]
    return response


class AwsRemaining(unittest.TestCase):
    def compare_projection(self, expected, received, *, key=""):
        if key in TIMESTAMPS:
            assert isinstance(received, datetime)
        elif key in {"input", "output"} and isinstance(expected, str):
            self.assertEqual(json.loads(received), json.loads(expected))
        elif expected == "<shaped-not-asserted>":
            self.assertIsNotNone(received)
        elif isinstance(expected, dict):
            for field, value in expected.items():
                if field != "__type":
                    self.compare_projection(value, received[field], key=field)
        elif isinstance(expected, list):
            self.assertEqual(len(expected), len(received))
            for left, right in zip(expected, received):
                self.compare_projection(left, right)
        else:
            self.assertEqual(received, expected)

    def test_aws_wire_regressions(self):
        for file in sorted(FIXTURES.glob("*.json")):
            with self.subTest(fixture=file.stem), TemporaryDirectory() as folder:
                server = Server(folder).start()
                try:
                    self.replay(server, file)
                finally:
                    server.kill()

    def replay(self, server, file):
        fixture = json.loads(file.read_text())
        bindings = fixture["bindings"]
        variables = dict(
            account=ACCOUNT, region=REGION, role_arn=ROLE, role_name=ROLE.split("/")[-1]
        )
        variables["$generated_uuid"] = str(uuid4())
        variables.update(
            {b["name"]: b["pinned"] for b in bindings if b["kind"] == "input"}
        )
        for step in fixture["steps"]:
            if step["service"] != "states":
                continue
            op = step["operation"]
            with self.subTest(step=step["index"], operation=op):
                method = getattr(server.client, xform_name(op))
                args = render(step["input"]["body"], variables)
                expected = step["output"]
                if expected["status"] >= 400:
                    with self.assertRaises(ClientError) as raised:
                        method(**args)
                    actual = raised.exception.response
                    self.assertEqual(
                        actual["ResponseMetadata"]["HTTPStatusCode"], expected["status"]
                    )
                    self.assertEqual(
                        actual["Error"]["Code"],
                        expected["body"]["__type"].split("#")[-1],
                    )
                    continue
                if op == "DescribeExecution":
                    response = eventually(
                        lambda: r
                        if (r := method(**args))["status"] != "RUNNING"
                        else None
                    )
                else:
                    response = method(**args)
                self.assertEqual(
                    response["ResponseMetadata"]["HTTPStatusCode"], expected["status"]
                )
                for binding in bindings:
                    origin = binding.get("origin", {})
                    if origin.get("step") == step["index"]:
                        variables[binding["name"]] = read_path(response, origin["path"])
                if step["match"]["mode"] == "golden":
                    body = render(expected.get("body", {}), variables)
                    self.compare_projection(body, response)
