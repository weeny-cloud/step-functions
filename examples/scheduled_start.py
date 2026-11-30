"""Consume one Scheduler occurrence from a bound queue. Safe to invoke repeatedly."""

import hashlib
import json
import os

import boto3
from botocore.exceptions import ClientError


def consume(sqs, states, queue_url, machine):
    batch = sqs.receive_message(
        QueueUrl=queue_url, WaitTimeSeconds=2, MaxNumberOfMessages=1
    )
    if not batch.get("Messages"):
        return None
    message = batch["Messages"][0]
    envelope = json.loads(message["Body"])
    occurrence = json.dumps(
        [envelope["schedule"], envelope["scheduledTime"]], separators=(",", ":")
    )
    name = "schedule-" + hashlib.sha256(occurrence.encode()).hexdigest()
    payload = json.dumps(envelope["input"], separators=(",", ":"), sort_keys=True)
    try:
        arn = states.start_execution(stateMachineArn=machine, name=name, input=payload)[
            "executionArn"
        ]
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ExecutionAlreadyExists":
            raise
        arn = machine.replace(":stateMachine:", ":execution:", 1) + ":" + name
        if states.describe_execution(executionArn=arn)["input"] != payload:
            raise ValueError(
                "scheduled occurrence conflicts with stored execution input"
            ) from exc
    sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
    return arn


if __name__ == "__main__":

    def client(service, prefix):
        return boto3.client(
            service,
            endpoint_url=os.environ[prefix + "_ENDPOINT"],
            region_name=os.environ["AWS_REGION"],
            aws_access_key_id=os.environ[prefix + "_ACCESS_KEY"],
            aws_secret_access_key=os.environ[prefix + "_SECRET_KEY"],
        )

    arn = consume(
        client("sqs", "QUEUE"),
        client("stepfunctions", "WORKFLOW"),
        os.environ["START_QUEUE_URL"],
        os.environ["STATE_MACHINE_ARN"],
    )
    if arn:
        print(arn)
