import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
import os
from pathlib import Path
import subprocess
import threading

from temporalio import activity, workflow
from temporalio.client import Client
from temporalio.worker import Worker
from support import port


@workflow.defn(sandboxed=False)
class Receipt:
    @workflow.run
    async def run(self, p: dict):
        if not p["approved"]:
            raise ValueError("declined")
        if p["wait"]:
            await workflow.sleep(p["wait"])
        wid = workflow.info().workflow_id
        args = [p["order"], wid]
        mid = await workflow.execute_activity(
            "send", args=args, start_to_close_timeout=timedelta(seconds=10)
        )
        await workflow.execute_activity(
            "emit", args=[*args, mid], start_to_close_timeout=timedelta(seconds=10)
        )


class Activities:
    def __init__(self, d):
        self.d = d

    @activity.defn
    def send(self, order: str, wid: str) -> str:
        return self.d.send(order, wid)

    @activity.defn
    def emit(self, order: str, wid: str, mid: str) -> None:
        self.d.emit(order, wid, mid)


class Engine:
    def __init__(self, stack, tmp, d):
        grpc = port()
        binary = Path(os.environ["TEMPORAL_CLI"]).resolve()
        log = stack.enter_context((tmp / "temporal.log").open("w"))
        proc = subprocess.Popen(
            [
                binary,
                "server",
                "start-dev",
                "--ip",
                "127.0.0.1",
                "--port",
                str(grpc),
                "--headless",
                "--db-filename",
                str(tmp / "temporal.db"),
            ],
            stdout=log,
            stderr=log,
        )

        def stop():
            proc.terminate()
            proc.wait(timeout=15)

        stack.callback(stop)
        self.loop = asyncio.new_event_loop()
        thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        thread.start()

        def stop_loop():
            self.loop.call_soon_threadsafe(self.loop.stop)
            thread.join()
            self.loop.close()

        stack.callback(stop_loop)
        executor = stack.enter_context(ThreadPoolExecutor(16))

        async def connect():
            for _ in range(100):
                try:
                    self.client = await Client.connect(f"127.0.0.1:{grpc}")
                    break
                except RuntimeError:
                    if proc.poll() is not None:
                        raise RuntimeError((tmp / "temporal.log").read_text())
                    await asyncio.sleep(0.1)
            else:
                raise TimeoutError("Temporal did not accept a client connection")
            act = Activities(d)
            self.worker = Worker(
                self.client,
                task_queue="receipts",
                workflows=[Receipt],
                activities=[act.send, act.emit],
                activity_executor=executor,
            )
            await self.worker.__aenter__()

        self.sync(connect())
        stack.callback(lambda: self.sync(self.worker.__aexit__(None, None, None)))

    def sync(self, awaitable):
        return asyncio.run_coroutine_threadsafe(awaitable, self.loop).result(
            timeout=120
        )

    def prepare(self, wait):
        self.wait = wait

    def start(self, p):
        h = self.sync(
            self.client.start_workflow(
                Receipt.run,
                dict(p, wait=self.wait),
                id=p["order"],
                task_queue="receipts",
            )
        )
        return h.id

    def status(self, wid):
        return self.sync(self.client.get_workflow_handle(wid).describe()).status.name
