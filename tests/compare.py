"""Replay the supported Step Functions calls from pinned AWS wire recordings via boto3."""

import argparse
import configparser
from datetime import datetime
import json
from pathlib import Path
import re
import tempfile
from uuid import uuid4

from botocore import xform_name
from botocore.exceptions import ClientError
from support import ACCOUNT, REGION, ROLE, Server, eventually, sdk

FIXTURES = Path(__file__).with_name("fixtures")


def render(value, variables):
    if isinstance(value, dict):
        return {k: render(v, variables) for k, v in value.items()}
    if isinstance(value, list):
        return [render(v, variables) for v in value]
    if isinstance(value, str):
        token = re.fullmatch(r"\{\{([^}]+)\}\}", value)
        if token:
            return variables[token[1]]
        return re.sub(r"\{\{([^}]+)\}\}", lambda m: str(variables[m[1]]), value)
    return value


def differences(want, got, path="$", policies=None):
    policies = policies or {}
    policy = policies.get(path, "")
    if policy.startswith("shape:regex:"):
        return (
            []
            if isinstance(got, str) and re.fullmatch(policy[12:], got)
            else [f"{path}: unexpected shape"]
        )
    if policy == "shape:timestamp-epoch-ms":
        return (
            []
            if isinstance(got, datetime) and got.microsecond % 1000 == 0
            else [f"{path}: invalid timestamp"]
        )

    if isinstance(want, dict) and isinstance(got, dict):
        issues = []
        for k in sorted(want.keys() | got.keys()):
            if k in ("ResponseMetadata", "__type"):
                continue
            if k not in want or k not in got:
                issues.append(f"{path}.{k}: {'extra' if k in got else 'missing'}")
            else:
                issues.extend(differences(want[k], got[k], path + "." + k, policies))
        return issues
    if isinstance(want, list) and isinstance(got, list) and len(want) == len(got):
        return [
            d
            for i, (a, b) in enumerate(zip(want, got))
            for d in differences(a, b, f"{path}[{i}]", policies)
        ]
    if want == "<shaped-not-asserted>":
        return []
    if isinstance(want, (int, float)) and isinstance(got, datetime):
        return []
    return [] if want == got else [f"{path}: value differs"]


def replay(client, fixture):
    data = json.loads(fixture.read_text())
    suffix = str(uuid4())
    variables = dict(
        account=ACCOUNT,
        region=REGION,
        role_arn=ROLE,
        name="choice-" + suffix,
        sm_name="history-" + suffix,
        exec_a="run",
        **{"$generated_uuid": suffix},
    )
    rows = []
    for step in data["steps"]:
        op = step["operation"]
        if step["service"] != "states" or op == "DeleteStateMachine":
            continue
        args = render(step["input"]["body"], variables)
        want = step["output"]
        try:
            method = getattr(client, xform_name(op))
            result = method(**args)
            if op == "DescribeExecution" and "max-results" in fixture.stem:

                def finished():
                    r = method(**args)
                    return r if r["status"] != "RUNNING" else None

                result = eventually(finished)
            status = result["ResponseMetadata"]["HTTPStatusCode"]
            for b in data["bindings"]:
                origin = b.get("origin", {})
                if origin.get("step") == step["index"]:
                    v = result[origin["path"][2:]]
                    if b.get("transform"):
                        v = v.rsplit(b["transform"]["sep"], 1)[-1]
                    variables[b["name"]] = v
            if status != want["status"]:
                issues = []
            elif "body" in want:
                expected = render(want["body"], variables)
                for policy in step.get("match", {}).get("overrides", []):
                    if policy["policy"] == "expect_absent":
                        expected.pop(policy["path"][2:], None)
                issues = differences(
                    expected,
                    result,
                    policies={
                        p["path"]: p["policy"]
                        for p in step.get("match", {}).get("overrides", [])
                    },
                )
            else:
                issues = []
        except ClientError as exc:
            exc_response = exc.response
            status = exc.response["ResponseMetadata"]["HTTPStatusCode"]
            expected = want.get("body", {}).get("__type", "").split("#")[-1]
            actual = exc.response["Error"]["Code"]
            issues = (
                []
                if actual == expected
                else [f"expected {expected or 'success'}, received {actual}"]
            )
            if actual == expected and "message" in want.get("body", {}):
                if exc.response["Error"]["Message"] != render(
                    want["body"]["message"], variables
                ):
                    issues.append("$.message: value differs")
        if status == want["status"] and step.get("match", {}).get("mode") == "golden":
            meta = (result if status == 200 else exc_response)["ResponseMetadata"][
                "HTTPHeaders"
            ]
            for key, value in want.get("headers", {}).items():
                got = meta.get(key.lower())
                if value == "<shaped-not-asserted>":
                    if not got:
                        issues.append(f"header {key}: missing")
                elif got != value:
                    issues.append(f"header {key}: value differs")
        if status != want["status"]:
            issues.append(f"HTTP {status}, expected {want['status']}")
        rows.append(
            {
                "fixture": fixture.stem,
                "step": step["index"],
                "operation": op,
                "differences": issues,
            }
        )
    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--emulator-dir",
        type=Path,
        help="AWS-generated directory containing emulator_credentials and ca.pem",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="fail if a difference changes from the reviewed baseline",
    )
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        server = Server(tmp).start()
        try:
            clients = {"weeny": server.client}
            if args.emulator_dir:
                directory = args.emulator_dir
                cfg = configparser.ConfigParser()
                cfg.read(directory / "emulator_credentials")
                credentials = (
                    next(iter(cfg.values()))
                    if cfg.defaults()
                    else cfg[cfg.sections()[0]]
                )

                def emulator(service):
                    return sdk(
                        service,
                        "https://127.0.0.1:" + directory.name,
                        credentials["aws_access_key_id"],
                        credentials["aws_secret_access_key"],
                        verify=str(directory / "ca.pem"),
                    )

                iam = emulator("iam")
                try:
                    iam.create_role(
                        RoleName="workflow",
                        AssumeRolePolicyDocument=json.dumps(
                            {
                                "Version": "2012-10-17",
                                "Statement": [
                                    {
                                        "Effect": "Allow",
                                        "Principal": {
                                            "Service": "states.amazonaws.com"
                                        },
                                        "Action": "sts:AssumeRole",
                                    }
                                ],
                            }
                        ),
                    )
                except iam.exceptions.EntityAlreadyExistsException:
                    pass
                clients["aws_emulator"] = emulator("stepfunctions")
            results = {
                name: [
                    row
                    for fixture in sorted(FIXTURES.glob("*.json"))
                    for row in replay(client, fixture)
                ]
                for name, client in clients.items()
            }
            print(json.dumps(results, indent=2))
            if args.check:
                baseline = json.loads(
                    (Path(__file__).parents[1] / "docs/comparison.json").read_text()
                )
                for name, rows in results.items():
                    if rows != baseline[name]:
                        raise SystemExit(f"{name} differs from reviewed SDK comparison")
        finally:
            server.kill()


if __name__ == "__main__":
    main()
