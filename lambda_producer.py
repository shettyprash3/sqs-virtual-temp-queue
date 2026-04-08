"""
Lambda Producer — sends a request and waits for a response on a virtual temp queue.

Environment variables:
    HOST_QUEUE_URL  — pre-provisioned SQS host queue for responses
    REQUEST_QUEUE_URL — SQS queue where consumers pick up work
    TIMEOUT_SECONDS — max wait time for response (default: 600)
"""

import json
import logging
import os

from virtual_queue_client import VirtualQueueClient

logger = logging.getLogger()
logger.setLevel(logging.INFO)

HOST_QUEUE_URL = os.environ["HOST_QUEUE_URL"]
REQUEST_QUEUE_URL = os.environ["REQUEST_QUEUE_URL"]
TIMEOUT_SECONDS = int(os.environ.get("TIMEOUT_SECONDS", "600"))


def handler(event, context):
    client = VirtualQueueClient(host_queue_url=HOST_QUEUE_URL)

    # Build the request payload from the incoming event
    request_body = json.dumps(event)

    logger.info("Sending request and waiting for response (timeout: %ds)", TIMEOUT_SECONDS)

    response = client.send_and_wait(
        request_queue_url=REQUEST_QUEUE_URL,
        message_body=request_body,
        timeout_seconds=TIMEOUT_SECONDS,
    )

    if response is None:
        logger.error("Timed out waiting for response")
        return {
            "statusCode": 504,
            "body": json.dumps({"error": "Response timeout"}),
        }

    logger.info("Response received: %s", response["message_id"])
    return {
        "statusCode": 200,
        "body": response["body"],
    }
