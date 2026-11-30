"""Compare durable receipt workflows with real, correlated SQS and EventBridge effects."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import math
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from support import ROOT, Server, eventually
from stack import services

SECRET = "isolated-local-fixture-secret-123456789"


class Destinations:
    def __init__(self, stack, directory, bin_dir):
        self.endpoints, clients, self.queues, self.credentials = services(
            stack, directory, bin_dir
        )
        self.sqs, self.events = clients["sqs"], clients["events"]

    def send(self, order, execution):
        result = self.sqs.send_message(
            QueueUrl=self.queues["receipts"],
            MessageBody=json.dumps(
                {"order": order, "execution": execution}, separators=(",", ":")
            ),
        )
        return result["MessageId"]

    def emit(self, order, execution, message_id):
        result = self.events.put_events(
            Entries=[
                {
                    "Source": "orders",
                    "DetailType": "ReceiptQueued",
                    "EventBusName": "default",
                    "Resources": [execution, "receipt-benchmark"],
                    "Detail": json.dumps(
                        {"order": order, "messageId": message_id}, separators=(",", ":")
                    ),
                }
            ]
        )
        assert result["FailedEntryCount"] == 0 and result["Entries"][0]["EventId"]

    def check(self, expected):
        def drain(queue):
            rows = {}
            deadline = time.monotonic() + 60
            while len(rows) < len(expected) and time.monotonic() < deadline:
                msgs = self.sqs.receive_message(
                    QueueUrl=self.queues[queue],
                    MaxNumberOfMessages=10,
                    WaitTimeSeconds=1,
                    VisibilityTimeout=43200,
                ).get("Messages", [])
                for m in msgs:
                    body = json.loads(m["Body"])
                    if queue == "receipts":
                        order = body["order"]
                        assert body["execution"] == expected[order]
                        mid = m["MessageId"]
                    else:
                        assert body["detail-type"] == "ReceiptQueued"
                        order = body["detail"]["order"]
                        assert body["resources"][0] == expected[order]
                        mid = body["detail"]["messageId"]
                    assert order not in rows, (queue, order)
                    rows[order] = mid
            assert rows.keys() == expected.keys(), (queue, len(rows), len(expected))
            assert not self.sqs.receive_message(
                QueueUrl=self.queues[queue], WaitTimeSeconds=1
            ).get("Messages"), queue
            return rows

        assert drain("receipts") == drain("outcomes")


class Weeny:
    def __init__(self, stack, tmp, d, voters=1):
        self.queue = d.queues["receipts"]
        queues = {self.queue: dict(d.credentials, endpoint=d.endpoints["sqs"])}
        buses = {
            "default": {
                "endpoint": d.endpoints["events"],
                "access_key": "events",
                "secret_key": SECRET,
            }
        }
        if voters == 1:
            self.s = Server(tmp, queues, buses).start()
            stack.callback(self.s.kill)
        else:
            from test_cluster import Node

            nodes = []
            for voter in (1, 2, 3):
                node = Node(tmp, voter, queues, buses=buses, snapshot_interval=1024)
                stack.callback(node.kill)
                nodes.append(node.start())
            first = nodes[0]
            result, body = first.http(
                first.admin, "/cluster/initialize", {n.voter: n.peer for n in nodes}
            )
            if result != 204:
                raise RuntimeError(body)
            self.s = eventually(
                lambda: next((n for n in nodes if n.ready()), None), timeout=15
            )

    def prepare(self, wait):
        states = json.loads((ROOT / "examples/receipt.asl.json").read_text())["States"]
        if wait:
            states["Settle"]["Seconds"] = wait
        else:
            del states["Settle"]
            states["Check order"]["Choices"][0]["Next"] = "Queue receipt"
        states["Queue receipt"]["Parameters"]["QueueUrl"] = self.queue
        self.machine = self.s.create(states, f"receipt-{wait}")

    def start(self, p):
        return self.s.run(self.machine, p["order"], json.dumps(p))

    def status(self, wid):
        return self.s.describe(wid)["status"]


def trial(engine, targets, wait, rep, n, c):
    engine.prepare(wait)

    def run(i):
        p = {
            "order": f"r{rep}-w{wait}-{i}",
            "approved": True,
            "customerNote": "a" * 1024,
        }
        start = time.perf_counter()
        wid = engine.start(p)
        accepted = time.perf_counter()
        while True:
            state = engine.status(wid)
            if state in ("SUCCESS", "COMPLETED", "SUCCEEDED"):
                break
            if (
                state not in ("RUNNING", "PENDING", "ENQUEUED")
                or time.perf_counter() - start > 120
            ):
                raise RuntimeError((wid, state))
            time.sleep(0.020)
        end = time.perf_counter()
        return (p["order"], wid, (accepted - start) * 1000, (end - start) * 1000)

    with ThreadPoolExecutor(c) as pool:
        warm = list(pool.map(run, range(-c, 0)))
        start = time.perf_counter()
        rows = list(pool.map(run, range(n)))
        elapsed = time.perf_counter() - start
    expected = {order: wid for order, wid, _, _ in warm + rows}
    assert len(expected) == len(set(expected.values())) == n + c
    targets.check(expected)

    def pct(index):
        vals = sorted(row[index] for row in rows)
        return [
            round(vals[math.ceil(len(vals) * p / 100) - 1], 2) for p in (50, 95, 99)
        ]

    return dict(
        repetition=rep,
        wait_s=wait,
        n=n,
        concurrency=c,
        elapsed_s=round(elapsed, 4),
        runs_s=round(n / elapsed, 3),
        start_ms=pct(2),
        completion_ms=pct(3),
        verified_pairs=n + c,
        samples_ms=[[round(r[2], 3), round(r[3], 3)] for r in rows],
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("engine", choices=["weeny", "dbos", "temporal", "conductor"])
    ap.add_argument("--bin-dir", type=Path, required=True)
    ap.add_argument("--weeny-voters", type=int, choices=(1, 3), default=1)
    ap.add_argument("--count", type=int, default=128)
    ap.add_argument("--concurrency", type=int, default=16)
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--offset", type=int, default=0)
    ap.add_argument(
        "--wait", type=int, choices=[0, 1], help="run just this timer condition"
    )
    ap.add_argument("--output", type=Path, required=True)
    args = ap.parse_args()
    if min(args.count, args.concurrency, args.reps) < 1:
        ap.error("count, concurrency and reps must be positive")
    if args.weeny_voters != 1 and args.engine != "weeny":
        ap.error("--weeny-voters is only available with weeny")
    with args.output.open("x") as out:
        for rep in range(args.offset, args.offset + args.reps):
            with TemporaryDirectory() as td, ExitStack() as stack:
                tmp = Path(td)
                d = Destinations(stack, tmp, args.bin_dir.resolve())
                if args.engine == "weeny":
                    engine = Weeny(stack, tmp, d, args.weeny_voters)
                else:
                    from importlib import import_module

                    engine = import_module("peer_" + args.engine).Engine(stack, tmp, d)
                waits = (0, 1) if rep % 2 == 0 else (1, 0)
                for wait in waits if args.wait is None else (args.wait,):
                    row = dict(
                        engine=args.engine,
                        weeny_voters=args.weeny_voters
                        if args.engine == "weeny"
                        else None,
                        **trial(engine, d, wait, rep, args.count, args.concurrency),
                    )
                    print(json.dumps(row), file=out, flush=True)
                    print(
                        {k: v for k, v in row.items() if k != "samples_ms"}, flush=True
                    )


if __name__ == "__main__":
    main()
