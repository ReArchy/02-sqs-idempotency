# 02 · Why One Queue Crash Can Double-Charge You (SQS + DynamoDB Idempotency)

Interactive AWS-style architecture simulator (**[Launch Live Simulator](https://rearchy.github.io/02-sqs-idempotency/)**) and runnable Python demo showing why **SQS Standard** can deliver the same `MessageId` twice with a new `ReceiptHandle`, and how one **DynamoDB conditional write** (`attribute_not_exists(pk)`) prevents a silent overwrite and duplicate downstream charge.

## Interactive Browser Simulator (Zero Install)
Open **[https://rearchy.github.io/02-sqs-idempotency/](https://rearchy.github.io/02-sqs-idempotency/)** (or serve `docs/index.html` locally) to:
- Click **Simulate Crash & Retry** or **Play 42.8s Story** to watch `Order #1042` travel `Checkout UI -> Amazon SQS -> AWS Lambda -> Amazon DynamoDB`
- Toggle **Condition Guard: ON / OFF** and watch Attempt 2 either overwrite row `1042` blindly (`2` charges) or bounce safely with `ConditionalCheckFailedException` (`1` charge)

## Run Locally in 1 Command (Zero Dependencies)
```powershell
python -B demo.py --guard off
python -B demo.py --guard on
```

Expected output with `--guard on`:
```text
SEND order=1042 MessageId=msg-8f3a (guard=ON)
DELIVERY #1 MessageId=msg-8f3a ReceiptHandle=rh-A ReceiveCount=1
SAVE order 1042 on attempt 1. Crash before DeleteMessage -> visibility resets to 0s...
DELIVERY #2 MessageId=msg-8f3a ReceiptHandle=rh-B ReceiveCount=2
BLOCKED Attempt 2 (attribute_not_exists(pk) failed for pk=1042)
RESULT deliveries=2 / writes_applied=1 / charges=1 / stored={'pk': '1042', 'attempt': 1}
```

## Official AWS References
- [SQS Visibility Timeout](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html)
- [SQS Message Identifiers (`MessageId` vs `ReceiptHandle`)](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-queue-message-identifiers.html)
- [DynamoDB Conditional Writes (`PutItem`)](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_PutItem.html)
