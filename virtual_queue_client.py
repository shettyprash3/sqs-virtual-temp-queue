"""
SQS Virtual Temporary Queue Client for Python (boto3)

Replicates the Java SQS Temporary Queue Client pattern:
- Uses a single pre-provisioned host queue
- Multiplexes virtual queues via message attributes
- No CreateQueue/DeleteQueue API calls at runtime
- Per-request virtual queue isolation without correlation ID tracking

Usage:
    client = VirtualQueueClient(host_queue_url="https://sqs.us-east-1.amazonaws.com/123456789/my-host-queue")

    # Producer: send request and wait for response
    response = client.send_and_wait(
        request_queue_url="https://sqs.us-east-1.amazonaws.com/123456789/request-queue",
        message_body='{"action": "process", "payload": "..."}',
        timeout_seconds=600,  # 10 minutes
    )

    # Consumer: receive request, process, send response
    client.send_response(
        virtual_queue_id=request_msg["virtual_queue_id"],
        message_body='{"status": "complete", "result": "..."}',
    )
"""

import json
import time
import uuid
import logging
from typing import Any

import boto3

logger = logging.getLogger(__name__)

VIRTUAL_QUEUE_ATTR = "VirtualQueueId"


class VirtualQueueClient:
    """Lightweight SQS virtual temporary queue client."""

    def __init__(
        self,
        host_queue_url: str,
        sqs_client: Any | None = None,
        poll_interval_seconds: float = 1.0,
    ):
        self.host_queue_url = host_queue_url
        self.sqs = sqs_client or boto3.client("sqs")
        self.poll_interval = poll_interval_seconds

    def send_and_wait(
        self,
        request_queue_url: str,
        message_body: str,
        timeout_seconds: int = 600,
        message_attributes: dict | None = None,
    ) -> dict | None:
        """
        Send a request message and wait for a response on a virtual temp queue.

        1. Generates a unique virtual queue ID
        2. Sends the request to the request queue with the virtual queue ID as metadata
        3. Polls the host queue filtering for the matching virtual queue ID
        4. Returns the response message or None on timeout
        """
        virtual_queue_id = str(uuid.uuid4())
        logger.info("Created virtual queue: %s", virtual_queue_id)

        # Build message attributes — include the virtual queue ID so the
        # consumer knows where to send the response
        attrs = self._build_attributes(message_attributes)
        attrs[VIRTUAL_QUEUE_ATTR] = {
            "DataType": "String",
            "StringValue": virtual_queue_id,
        }

        # Send the request
        self.sqs.send_message(
            QueueUrl=request_queue_url,
            MessageBody=message_body,
            MessageAttributes=attrs,
        )
        logger.info("Request sent to %s", request_queue_url)

        # Poll the host queue for the response
        return self._poll_for_response(virtual_queue_id, timeout_seconds)

    def send_response(
        self,
        virtual_queue_id: str,
        message_body: str,
        message_attributes: dict | None = None,
    ) -> None:
        """
        Send a response to a virtual temporary queue (called by the consumer).

        Places the response on the host queue tagged with the virtual queue ID.
        """
        attrs = self._build_attributes(message_attributes)
        attrs[VIRTUAL_QUEUE_ATTR] = {
            "DataType": "String",
            "StringValue": virtual_queue_id,
        }

        self.sqs.send_message(
            QueueUrl=self.host_queue_url,
            MessageBody=message_body,
            MessageAttributes=attrs,
        )
        logger.info("Response sent to virtual queue: %s", virtual_queue_id)

    def _poll_for_response(
        self, virtual_queue_id: str, timeout_seconds: int
    ) -> dict | None:
        """Poll the host queue for a message matching the virtual queue ID."""
        deadline = time.time() + timeout_seconds
        logger.info(
            "Polling for response on virtual queue %s (timeout: %ds)",
            virtual_queue_id,
            timeout_seconds,
        )

        while time.time() < deadline:
            remaining = max(1, int(deadline - time.time()))
            # Use long polling — up to 20s per receive call
            wait_time = min(20, remaining)

            response = self.sqs.receive_message(
                QueueUrl=self.host_queue_url,
                MaxNumberOfMessages=10,
                WaitTimeSeconds=wait_time,
                MessageAttributeNames=[VIRTUAL_QUEUE_ATTR],
            )

            for msg in response.get("Messages", []):
                msg_vq_id = (
                    msg.get("MessageAttributes", {})
                    .get(VIRTUAL_QUEUE_ATTR, {})
                    .get("StringValue")
                )

                if msg_vq_id == virtual_queue_id:
                    # Found our response — delete it and return
                    self.sqs.delete_message(
                        QueueUrl=self.host_queue_url,
                        ReceiptHandle=msg["ReceiptHandle"],
                    )
                    logger.info("Response received on virtual queue %s", virtual_queue_id)
                    return {
                        "body": msg["Body"],
                        "message_id": msg["MessageId"],
                        "attributes": msg.get("MessageAttributes", {}),
                    }

                # Not ours — make it visible again immediately for other consumers
                self.sqs.change_message_visibility(
                    QueueUrl=self.host_queue_url,
                    ReceiptHandle=msg["ReceiptHandle"],
                    VisibilityTimeout=0,
                )

            # Brief pause if no messages returned to avoid tight loop
            if not response.get("Messages"):
                time.sleep(self.poll_interval)

        logger.warning("Timeout waiting for response on virtual queue %s", virtual_queue_id)
        return None

    @staticmethod
    def _build_attributes(extra: dict | None) -> dict:
        """Merge user-provided message attributes with a fresh dict."""
        attrs: dict = {}
        if extra:
            attrs.update(extra)
        return attrs
