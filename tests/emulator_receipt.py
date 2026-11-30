"""Run the repository's receipt ASL through a local AWS Emulator with generated credentials."""

import argparse
import configparser
import json
from pathlib import Path
from uuid import uuid4
from support import ROOT, ROLE, sdk, eventually


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    directory = parser.parse_args().directory
    cfg = configparser.ConfigParser()
    cfg.read(directory / "emulator_credentials")
    cred = cfg[cfg.sections()[0]]

    def client(name):
        return sdk(
            name,
            "https://127.0.0.1:" + directory.name,
            cred["aws_access_key_id"],
            cred["aws_secret_access_key"],
            verify=str(directory / "ca.pem"),
        )

    iam, states, sqs, events = (
        client(s) for s in ("iam", "stepfunctions", "sqs", "events")
    )
    try:
        iam.create_role(
            RoleName="workflow",
            AssumeRolePolicyDocument=json.dumps(
                {
                    "Version": "2012-10-17",
                    "Statement": [
                        {
                            "Effect": "Allow",
                            "Principal": {"Service": "states.amazonaws.com"},
                            "Action": "sts:AssumeRole",
                        }
                    ],
                }
            ),
        )
    except iam.exceptions.EntityAlreadyExistsException:
        pass
    suffix = uuid4().hex[:10]
    receipts = sqs.create_queue(QueueName="receipt-" + suffix)["QueueUrl"]
    observer = sqs.create_queue(QueueName="events-" + suffix)["QueueUrl"]

    def queue_arn(url):
        return sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])[
            "Attributes"
        ]["QueueArn"]

    observer_arn = queue_arn(observer)
    sqs.set_queue_attributes(
        QueueUrl=observer,
        Attributes={
            "Policy": json.dumps(
                {
                    "Version": "2012-10-17",
                    "Statement": [
                        {
                            "Effect": "Allow",
                            "Principal": {"Service": "events.amazonaws.com"},
                            "Action": "sqs:SendMessage",
                            "Resource": observer_arn,
                        }
                    ],
                }
            )
        },
    )
    events.put_rule(Name=suffix, EventPattern=json.dumps({"source": ["orders"]}))
    assert (
        events.put_targets(
            Rule=suffix, Targets=[{"Id": "observe", "Arn": observer_arn}]
        )["FailedEntryCount"]
        == 0
    )
    iam.put_role_policy(
        RoleName="workflow",
        PolicyName="receipt",
        PolicyDocument=json.dumps(
            {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Action": ["sqs:SendMessage"],
                        "Resource": queue_arn(receipts),
                    },
                    {
                        "Effect": "Allow",
                        "Action": ["events:PutEvents"],
                        "Resource": "arn:aws:events:us-east-1:000000000000:event-bus/default",
                    },
                ],
            }
        ),
    )
    definition = json.loads((ROOT / "examples/receipt.asl.json").read_text())
    definition["States"]["Queue receipt"]["Parameters"]["QueueUrl"] = receipts
    machine = states.create_state_machine(
        name="orders-" + suffix, roleArn=ROLE, definition=json.dumps(definition)
    )["stateMachineArn"]
    run = states.start_execution(
        stateMachineArn=machine,
        name="test",
        input='{"order":"order-17","approved":true}',
    )["executionArn"]

    def completed():
        r = states.describe_execution(executionArn=run)
        return r if r["status"] != "RUNNING" else None

    result = eventually(completed, 30)

    def receive(url):
        rows = sqs.receive_message(QueueUrl=url, WaitTimeSeconds=2).get("Messages", [])
        return json.loads(rows[0]["Body"]) if rows else None

    receipt = receive(receipts)
    outcome = receive(observer)
    assert result["status"] == "SUCCEEDED", result
    assert receipt == {"execution": run, "order": "order-17"}, receipt
    assert outcome["resources"] == [run, machine], outcome
    assert outcome["detail"] == {
        "order": "order-17",
        "messageId": json.loads(result["output"])["receipt"]["MessageId"],
    }
    print(
        json.dumps(
            {
                "status": result["status"],
                "error": result.get("error"),
                "cause": result.get("cause"),
                "output": result.get("output"),
                "receipt": receipt,
                "event": outcome,
                "history": [
                    e["type"]
                    for e in states.get_execution_history(executionArn=run)["events"]
                ],
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
