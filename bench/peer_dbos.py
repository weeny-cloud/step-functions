from dbos import DBOS, SetWorkflowID


@DBOS.step()
def send(order, execution):
    return destinations.send(order, execution)


@DBOS.step()
def publish(order, execution, mid):
    destinations.emit(order, execution, mid)


@DBOS.workflow()
def receipt(payload, wait):
    if not payload["approved"]:
        raise ValueError("declined")
    if wait:
        DBOS.sleep(wait)
    wid = DBOS.workflow_id
    mid = send(payload["order"], wid)
    publish(payload["order"], wid, mid)
    return mid


class Engine:
    def __init__(self, stack, tmp, d):
        global destinations
        destinations = d
        DBOS(
            config={
                "name": "receipt-bench",
                "system_database_url": f"sqlite:///{tmp}/dbos.sqlite",
                "enable_otlp": False,
                "log_level": "WARNING",
                "max_executor_threads": 32,
            }
        )
        DBOS.launch()
        stack.callback(DBOS.destroy)

    def prepare(self, wait):
        self.wait = wait

    def start(self, p):
        with SetWorkflowID(p["order"]):
            return DBOS.start_workflow(receipt, p, self.wait).workflow_id

    def status(self, wid):
        return DBOS.get_workflow_status(wid).status
