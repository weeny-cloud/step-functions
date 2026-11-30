"""Run the scheduled receipt example, or benchmark it, with three real local Weeny services."""

import argparse
from botocore.exceptions import EndpointConnectionError
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from urllib.request import urlopen

from support import ACCOUNT, REGION, ROLE, ROOT, Server, eventually, port, sdk

sys.path.insert(0, str(ROOT / "examples"))
from scheduled_start import consume


def launch(stack, tmp, binary, arguments, env=None):
    with (tmp / (binary.name + ".log")).open("w") as log:
        process = subprocess.Popen(
            [binary, *arguments], stdout=log, stderr=log, env=env
        )

    def stop():
        process.terminate()
        process.wait(timeout=10)

    stack.callback(stop)
    return process


def wait_ready(url, proc, log):
    def ready():
        if proc.poll() is not None:
            raise RuntimeError(log.read_text())
        try:
            with urlopen(url + "/healthz", timeout=1) as r:
                return 200 <= r.status < 300
        except OSError:
            return False

    eventually(ready)


def benchmark(server, machine, count, concurrency, label):
    def one(i):
        start = time.perf_counter()
        arn = server.run(
            machine,
            name=f"bench-{label}-{i}",
            data=json.dumps(
                {"order": f"order-{i}", "approved": True, "customerNote": "a" * 1024}
            ),
        )
        accepted = time.perf_counter()
        result = server.finished(arn, timeout=120)
        assert result["status"] == "SUCCEEDED", result
        return (accepted - start) * 1000, (time.perf_counter() - start) * 1000

    for i in range(-4, 0):
        one(i)
    start = time.perf_counter()
    with ThreadPoolExecutor(concurrency) as pool:
        pairs = list(pool.map(one, range(count)))
    elapsed = time.perf_counter() - start

    def stats(samples):
        values = sorted(samples)
        return {
            f"p{n}": round(values[math.ceil(len(values) * n / 100) - 1], 2)
            for n in (50, 95, 99)
        }

    return dict(
        workload=label,
        completed=count,
        concurrency=concurrency,
        seconds=round(elapsed, 3),
        executions_per_second=round(count / elapsed, 2),
        start_ms=stats(p[0] for p in pairs),
        observed_completion_ms=stats(p[1] for p in pairs),
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin-dir", type=Path, required=True)
    parser.add_argument("--benchmark", type=int, default=0)
    parser.add_argument("--concurrency", type=int, default=16)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        tmp = Path(tmp)
        endpoints = {}
        clients = {}
        for name in ("sqs", "events", "scheduler"):
            endpoints[name] = f"http://127.0.0.1:{port()}"
            clients[name] = sdk(
                name, endpoints[name], name, "isolated-local-fixture-secret-123456789"
            )
        sqs, events, scheduler = (clients[k] for k in ("sqs", "events", "scheduler"))
        binary = args.bin_dir / "weeny-queue"
        proc = launch(
            stack,
            tmp,
            binary,
            [
                "serve",
                "--listen",
                endpoints["sqs"][7:],
                "--public-url",
                endpoints["sqs"],
                "--region",
                REGION,
                "--data-dir",
                tmp / "queue",
            ],
            env=dict(
                os.environ,
                WEENY_QUEUE_ACCESS_KEY="sqs",
                WEENY_QUEUE_SECRET_KEY="isolated-local-fixture-secret-123456789",
            ),
        )

        def queue_ready():
            if proc.poll() is not None:
                raise RuntimeError((tmp / (binary.name + ".log")).read_text())
            try:
                sqs.list_queues()
                return True
            except EndpointConnectionError:
                return False

        eventually(queue_ready)
        queues = {
            name: sqs.create_queue(QueueName=name)["QueueUrl"]
            for name in ["starts", "receipts", "outcomes"]
        }

        def queue_arn(name):
            return f"arn:aws:sqs:{REGION}:{ACCOUNT}:{name}"

        def serve(service, cfg):
            conf = tmp / (service + ".json")
            conf.write_text(json.dumps(dict(cfg, region=REGION, account_id=ACCOUNT)))
            binary = args.bin_dir / (
                "weeny-" + {"events": "eventbridge", "scheduler": "scheduler"}[service]
            )
            process = launch(
                stack,
                tmp,
                binary,
                [
                    "serve",
                    "--listen",
                    endpoints[service][7:],
                    "--config",
                    conf,
                    "--data-dir",
                    tmp / service,
                ],
            )
            wait_ready(endpoints[service], process, tmp / (binary.name + ".log"))

        credentials = {
            "access_key": "sqs",
            "secret_key": "isolated-local-fixture-secret-123456789",
        }
        serve(
            "events",
            {
                "principals": {
                    "events": {
                        "secret_key": "isolated-local-fixture-secret-123456789",
                        "targets": [queue_arn("outcomes")],
                    }
                },
                "queues": {
                    queue_arn("outcomes"): {
                        "url": queues["outcomes"],
                        "credentials": credentials,
                    }
                },
            },
        )
        serve(
            "scheduler",
            {
                "principals": {
                    "scheduler": {
                        "secret_key": "isolated-local-fixture-secret-123456789",
                        "roles": [ROLE],
                    }
                },
                "roles": {
                    ROLE: {
                        "credentials": credentials,
                        "queues": {queue_arn("starts"): {"url": queues["starts"]}},
                    }
                },
            },
        )
        events.put_rule(Name="observe", EventPattern=json.dumps({"source": ["orders"]}))
        assert (
            events.put_targets(
                Rule="observe", Targets=[{"Id": "proof", "Arn": queue_arn("outcomes")}]
            )["FailedEntryCount"]
            == 0
        )
        server = Server(
            tmp,
            {queues["receipts"]: dict(credentials, endpoint=endpoints["sqs"])},
            {
                "default": dict(
                    endpoint=endpoints["events"],
                    access_key="events",
                    secret_key="isolated-local-fixture-secret-123456789",
                )
            },
        ).start()
        stack.callback(server.kill)
        states = json.loads((ROOT / "examples/receipt.asl.json").read_text())["States"]
        states["Queue receipt"]["Parameters"]["QueueUrl"] = queues["receipts"]
        machine = server.create(states, "scheduled-receipts")
        when = (datetime.now(timezone.utc) + timedelta(seconds=4)).strftime(
            "%Y-%m-%dT%H:%M:%S"
        )
        payload = {
            "schedule": "<aws.scheduler.schedule-arn>",
            "scheduledTime": "<aws.scheduler.scheduled-time>",
            "input": {"order": "order-17", "approved": True},
        }
        scheduler.create_schedule(
            Name="receipt-demo",
            ScheduleExpression=f"at({when})",
            FlexibleTimeWindow={"Mode": "OFF"},
            Target={
                "Arn": queue_arn("starts"),
                "RoleArn": ROLE,
                "Input": json.dumps(payload),
            },
        )
        arn = eventually(
            lambda: consume(sqs, server.client, queues["starts"], machine), timeout=35
        )
        run = server.finished(arn)
        assert run["status"] == "SUCCEEDED", run

        def observe(name):
            msgs = sqs.receive_message(QueueUrl=queues[name], WaitTimeSeconds=1).get(
                "Messages", []
            )
            return json.loads(msgs[0]["Body"]) if msgs else None

        receipt = eventually(lambda: observe("receipts"))
        event = eventually(lambda: observe("outcomes"))
        assert receipt == {"execution": arn, "order": "order-17"}
        assert (
            event["detail"]["messageId"]
            == json.loads(run["output"])["receipt"]["MessageId"]
        )
        assert event["detail"]["order"] == "order-17" and event["resources"] == [
            arn,
            machine,
        ]
        print(
            json.dumps(
                {
                    "scheduled_run": run["status"],
                    "receipt": receipt,
                    "event": event,
                    "history_events": len(server.history(arn)),
                }
            ),
            flush=True,
        )
        if args.benchmark:
            for wait in (1, 0):
                states["Settle"]["Seconds"] = wait
                label = f"receipt-wait-{wait}"
                a = server.create(states, label)
                print(
                    json.dumps(
                        benchmark(server, a, args.benchmark, args.concurrency, label)
                    ),
                    flush=True,
                )


if __name__ == "__main__":
    main()
