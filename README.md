# SQS Virtual Temporary Queue Client (Python)

Replicates the [Java SQS Temporary Queue Client](https://github.com/awslabs/amazon-sqs-java-temporary-queues-client) pattern in Python using boto3.

## How It Works

```
┌──────────────┐    request + virtual_queue_id    ┌──────────────┐
│   Producer   │ ──────────────────────────────►  │  Request      │
│   (Lambda)   │                                  │  Queue        │
│              │                                  └──────┬───────┘
│              │                                         │
│  polls host  │                                         ▼
│  queue for   │                                  ┌──────────────┐
│  matching    │    response + virtual_queue_id    │  Consumer     │
│  virtual_id  │ ◄──────────────────────────────  │  (Lambda)     │
│              │         via host queue            │              │
└──────────────┘                                  └──────────────┘
```

1. Producer generates a unique `virtual_queue_id` (UUID)
2. Producer sends request to the request queue with `virtual_queue_id` as a message attribute
3. Consumer picks up the request, processes it, sends response to the **host queue** tagged with the same `virtual_queue_id`
4. Producer polls the host queue, filtering for messages matching its `virtual_queue_id`
5. On match (or timeout), the producer returns — no queue to delete

## Infrastructure Required (via IaC)

- **Request Queue** — standard SQS queue where producers send work
- **Host Queue** — standard SQS queue for responses (virtual queues are multiplexed on top)
- Both queues provisioned via your IaC pipeline with required tagging, KMS encryption, and policies

## Lambda IAM Permissions

No `CreateQueue` or `DeleteQueue` needed. The Lambda roles only require:

- `sqs:SendMessage` / `sqs:ReceiveMessage` / `sqs:DeleteMessage` / `sqs:ChangeMessageVisibility` / `sqs:GetQueueAttributes`
- Scoped to the specific host and request queue ARNs
- KMS decrypt/generate permissions if using CMK encryption

## Files

| File | Purpose |
|---|---|
| `virtual_queue_client.py` | Core client library — send_and_wait, send_response, polling |
| `lambda_producer.py` | Producer Lambda — sends request, waits for response |
| `lambda_consumer.py` | Consumer Lambda — processes request, sends response |

## Key Differences from Java Client

| Java Client | This Python Client |
|---|---|
| Creates actual SQS virtual queues via API | Uses message attributes on a shared host queue |
| Requires `CreateQueue` permission | No `CreateQueue` needed |
| Managed by AWS library | ~100 lines of boto3 code |
| Automatic cleanup via `AmazonSQSIdleQueueDeletionPolicy` | No cleanup needed — no real queues created |

## Configuration

Set these environment variables on the Lambda functions:

```
HOST_QUEUE_URL=https://sqs.us-east-1.amazonaws.com/[account-id]/response-host-queue
REQUEST_QUEUE_URL=https://sqs.us-east-1.amazonaws.com/[account-id]/request-queue
TIMEOUT_SECONDS=600
```

## Notes

- Producer Lambda timeout should be set to at least `TIMEOUT_SECONDS` + 30s buffer (max Lambda timeout is 900s / 15 min)
- Host queue visibility timeout should be short (e.g., 5s) since non-matching messages are immediately made visible again
- For high-throughput scenarios, consider partitioning across multiple host queues
