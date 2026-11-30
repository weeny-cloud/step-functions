"""Check an exhausted standalone state volume in a disposable Linux container."""

import argparse
import json
from pathlib import Path
import subprocess
import tempfile
from urllib.error import URLError
from urllib.request import urlopen

from botocore.exceptions import ClientError

from support import BIN, ROLE, Server, eventually


def docker(*args, check=True):
    return subprocess.run(
        ["docker", *args], check=check, capture_output=True, text=True, timeout=45
    )


def check(image):
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        server = Server(tmp)
        cfg = tmp / "config.json"
        cfg.write_text(json.dumps(dict(server.config, listen="0.0.0.0:8620")))
        container = docker(
            "run",
            "--rm",
            "--detach",
            "--tmpfs",
            "/state:rw,size=4m",
            "--publish",
            f"{server.endpoint.removeprefix('http://')}:8620",
            "--mount",
            f"type=bind,src={BIN},dst=/service,readonly",
            "--mount",
            f"type=bind,src={cfg},dst=/config.json,readonly",
            image,
            "sleep",
            "infinity",
        ).stdout.strip()
        try:

            def ready():
                try:
                    with urlopen(server.endpoint + "/healthz", timeout=1) as response:
                        return response.status == 200
                except (OSError, URLError):
                    return False

            def launch():
                docker(
                    "exec",
                    "--detach",
                    container,
                    "sh",
                    "-ec",
                    'echo "$$" > /state/service.pid; exec /service /config.json /state > /tmp/service.log 2>&1',
                )
                eventually(ready)

            launch()
            machine = server.create(
                {"pause": {"Type": "Wait", "Seconds": 600, "End": True}}, "durable"
            )
            execution = server.run(machine, "acknowledged")
            eventually(
                lambda: any(
                    e["type"] == "WaitStateEntered" for e in server.history(execution)
                )
            )
            fill = docker(
                "exec",
                container,
                "dd",
                "if=/dev/zero",
                "of=/state/pressure",
                "bs=65536",
                check=False,
            )
            assert fill.returncode and "No space left on device" in fill.stderr, fill
            raw = json.dumps(
                {
                    "Comment": "a" * 750_000,
                    "StartAt": "done",
                    "States": {"done": {"Type": "Succeed"}},
                }
            )
            try:
                server.client.create_state_machine(
                    name="must-not-ack", roleArn=ROLE, definition=raw
                )
            except ClientError as error:
                assert error.response["ResponseMetadata"]["HTTPStatusCode"] == 500, (
                    error
                )
            else:
                raise AssertionError("an uncommittable state machine was acknowledged")

            docker(
                "exec",
                container,
                "sh",
                "-ec",
                'rm /state/pressure; kill -KILL "$(cat /state/service.pid)"',
            )
            eventually(lambda: not ready())
            launch()
            assert server.describe(execution)["status"] == "RUNNING"
            assert server.history(execution)[0]["type"] == "ExecutionStarted"
            assert [
                m["name"] for m in server.client.list_state_machines()["stateMachines"]
            ] == ["durable"]
            assert (
                server.describe(server.run(machine, "after-recovery"))["status"]
                == "RUNNING"
            )
            print(
                "Disk-full write refused. The prior run survived restart and new writes resumed."
            )
        finally:
            docker("kill", container, check=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", default="ubuntu:24.04")
    check(parser.parse_args().image)
