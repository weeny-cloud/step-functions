from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import subprocess
import threading
import time
import httpx
from support import port


class Engine:
    def __init__(self, stack, tmp, d):
        self.d = d
        listen = port()
        jar = Path(os.environ["CONDUCTOR_JAR"]).resolve()
        java = Path(os.environ["CONDUCTOR_JAVA"]).resolve()
        log = stack.enter_context((tmp / "conductor.log").open("w"))
        proc = subprocess.Popen(
            [
                java,
                "-Xms256m",
                "-Xmx1g",
                "-jar",
                jar,
                "--server.address=127.0.0.1",
                f"--server.port={listen}",
                "--spring.datasource.url=jdbc:sqlite:bench.db?busy_timeout=15000&journal_mode=WAL",
                "--conductor.db.type=sqlite",
                "--conductor.queue.type=sqlite",
                "--conductor.indexing.type=sqlite",
                "--loadSample=false",
            ],
            cwd=tmp,
            stdout=log,
            stderr=log,
        )

        def stop():
            proc.terminate()
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

        stack.callback(stop)
        self.api = stack.enter_context(
            httpx.Client(
                base_url=f"http://127.0.0.1:{listen}/api/", timeout=15, trust_env=False
            )
        )
        deadline = time.monotonic() + 75
        while time.monotonic() < deadline and proc.poll() is None:
            try:
                if self.api.get("metadata/workflow").is_success:
                    break
            except httpx.TransportError:
                pass
            time.sleep(0.2)
        else:
            raise RuntimeError((tmp / "conductor.log").read_text()[-10000:])
        task_defs = [
            dict(
                name=name,
                retryCount=0,
                timeoutSeconds=90,
                responseTimeoutSeconds=60,
                ownerEmail="bench@example.org",
            )
            for name in ("send_receipt", "emit_outcome")
        ]
        self.req("POST", "metadata/taskdefs", json=task_defs)
        self.done = threading.Event()
        self.error = None
        self.pool = stack.enter_context(ThreadPoolExecutor(16))
        pollers = [
            threading.Thread(target=self.poll, args=(t["name"],), daemon=True)
            for t in task_defs
        ]
        for t in pollers:
            t.start()

        def stop_workers():
            self.done.set()
            for t in pollers:
                t.join(timeout=15)

        stack.callback(stop_workers)
        self.registered = set()

    def req(self, method, path, **kwargs):
        r = self.api.request(method, path, **kwargs)
        if not r.is_success:
            raise RuntimeError((method, path, r.status_code, r.text[:800]))
        return r

    def perform(self, task):
        try:
            p = task["inputData"]
            wid = task["workflowInstanceId"]
            if task["taskType"] == "send_receipt":
                output = {"id": self.d.send(p["order"], wid)}
            else:
                self.d.emit(p["order"], wid, p["id"])
                output = {}
            self.req(
                "POST",
                "tasks",
                json=dict(
                    workflowInstanceId=wid,
                    taskId=task["taskId"],
                    status="COMPLETED",
                    outputData=output,
                    workerId="receipt-worker",
                ),
            )
        except Exception as e:
            self.error = e

    def poll(self, name):
        try:
            while not self.done.is_set():
                batch = self.req(
                    "GET",
                    "tasks/poll/batch/" + name,
                    params={"workerid": "receipt-worker", "count": 16, "timeout": 100},
                ).json()
                for task in batch:
                    self.pool.submit(self.perform, task)
                if not batch:
                    self.done.wait(0.01)
        except Exception as e:
            self.error = e

    def prepare(self, wait):
        self.name = "receipts_" + str(wait)
        if self.name in self.registered:
            return

        def task(name, ref, kind, params):
            return {
                "name": name,
                "taskReferenceName": ref,
                "type": kind,
                "inputParameters": params,
            }

        wait_task = task(
            "settle", "settle_ref", "WAIT", {"duration": f"{wait} seconds"}
        )
        send = task(
            "send_receipt", "send_ref", "SIMPLE", {"order": "${workflow.input.order}"}
        )
        emit = task(
            "emit_outcome",
            "emit_ref",
            "SIMPLE",
            {"order": "${workflow.input.order}", "id": "${send_ref.output.id}"},
        )
        choose = task(
            "approved",
            "choose_ref",
            "SWITCH",
            {"approved": "${workflow.input.approved}"},
        )
        choose.update(
            evaluatorType="value-param",
            expression="approved",
            decisionCases={"true": ([wait_task] if wait else []) + [send, emit]},
            defaultCase=[
                task(
                    "declined",
                    "declined_ref",
                    "TERMINATE",
                    {"terminationStatus": "FAILED"},
                )
            ],
        )
        self.req(
            "POST",
            "metadata/workflow",
            json={
                "name": self.name,
                "version": 1,
                "schemaVersion": 2,
                "ownerEmail": "bench@example.org",
                "tasks": [choose],
                "outputParameters": {"id": "${send_ref.output.id}"},
            },
        )
        self.registered.add(self.name)

    def start(self, p):
        return self.req(
            "POST",
            "workflow",
            json={
                "name": self.name,
                "version": 1,
                "correlationId": p["order"],
                "input": p,
            },
        ).text.strip('"')

    def status(self, wid):
        if self.error:
            raise self.error
        r = self.req("GET", "workflow/" + wid, params={"includeTasks": "false"}).json()
        if r["status"] not in ("RUNNING", "COMPLETED"):
            raise RuntimeError(r.get("reasonForIncompletion"))
        return r["status"]
