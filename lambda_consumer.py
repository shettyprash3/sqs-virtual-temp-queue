"""
Lambda Consumer — processes requests and sends responses to virtual temp queues.

Triggered by the request SQS queue (event source mapping).

Environment variables:
    HOST_QUEUE_URL — pre-provisioned SQS host queue for responses
"""

import json
import logging
import os
import time

from virtual_queue_client import VirtualQueueClient, VIRTUAL_QUEUE_ATTR

logger = logging.getLogger()
logger.setLevel(logging.INFO)

HOST_QUEUE_URL = os.environ["HOST_QUEUE_URL"]


def handler(event, context):
    client = VirtualQueueClient(host_queue_url=HOST_QUEUE_URL)

    for record in event.get("Records", []):
        # Extract the virtual queue ID from the request message
        virtual_queue_id = (
            record.get("messageAttributes", {})
            .get(VIRTUAL_QUEUE_ATTR, {})
            .get("stringValue")
        )

        if not virtual_queue_id:
            logger.error("Request missing %s attribute, skipping", VIRTUAL_QUEUE_ATTR)
            continue

        request_body = json.loads(record["body"])
        logger.info(
            "Processing request for virtual queue %s", virtual_queue_id
        )

        # ---- Your business logic here ----
        result = process_request(request_body)
        # ----------------------------------

        # Send the response back on the virtual temp queue
        client.send_response(
            virtual_queue_id=virtual_queue_id,
            message_body=json.dumps(result),
        )

    return {"statusCode": 200}


def process_request(request: dict) -> dict:
    """
    Replace this with actual business logic.
    This stub simulates a 5-10 second processing time.
    """
    time.sleep(5)
    return {
        "status": "complete",
        "input": request,
        "processed_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
