"""Zero-dependency local simulation of Episode 02: SQS Retry + DynamoDB Idempotency.

Run with --guard on (default) or --guard off to compare duplicate delivery handling:
    python -B demo.py --guard off
    python -B demo.py --guard on
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass


class ConditionalCheckFailedException(RuntimeError):
    """Raised when DynamoDB attribute_not_exists(pk) rejects an existing key."""


@dataclass
class Message:
    message_id: str
    receipt_handle: str
    body: str
    receive_count: int = 0


class InMemorySQS:
    def __init__(self) -> None:
        self._queue: list[dict] = []
        self._msg_seq = 0

    def send_message(self, body: str) -> str:
        self._msg_seq += 1
        msg_id = f"msg-{0x8f39 + self._msg_seq:04x}"
        self._queue.append({"message_id": msg_id, "body": body, "receive_count": 0, "visible": True})
        return msg_id

    def receive_message(self) -> Message | None:
        for item in self._queue:
            if item["visible"]:
                item["visible"] = False
                item["receive_count"] += 1
                handle = f"rh-{chr(64 + item['receive_count'])}"
                item["active_handle"] = handle
                return Message(item["message_id"], handle, item["body"], item["receive_count"])
        return None

    def change_message_visibility(self, receipt_handle: str, visibility_timeout: int) -> None:
        if visibility_timeout == 0:
            for item in self._queue:
                if item.get("active_handle") == receipt_handle:
                    item["visible"] = True

    def delete_message(self, receipt_handle: str) -> None:
        self._queue = [item for item in self._queue if item.get("active_handle") != receipt_handle]


class InMemoryOrdersTable:
    def __init__(self) -> None:
        self.rows: dict[str, dict] = {}
        self.writes_applied = 0

    def put_item(self, item: dict, *, guard: bool) -> None:
        pk = item["pk"]
        if guard and pk in self.rows:
            raise ConditionalCheckFailedException(f"attribute_not_exists(pk) failed for pk={pk}")
        self.rows[pk] = dict(item)
        self.writes_applied += 1


def run_demo(*, guard: bool) -> int:
    sqs = InMemorySQS()
    orders_table = InMemoryOrdersTable()
    charges_triggered = 0

    msg_id = sqs.send_message('{"order":"1042","amount":4999}')
    print(f"SEND order=1042 MessageId={msg_id} (guard={'ON' if guard else 'OFF'})")

    first = sqs.receive_message()
    assert first is not None
    print(f"DELIVERY #1 MessageId={first.message_id} ReceiptHandle={first.receipt_handle} ReceiveCount={first.receive_count}")
    orders_table.put_item({"pk": "1042", "attempt": 1}, guard=guard)
    charges_triggered += 1
    print("SAVE order 1042 on attempt 1. Crash before DeleteMessage -> visibility resets to 0s...")
    sqs.change_message_visibility(first.receipt_handle, 0)

    second = sqs.receive_message()
    assert second is not None
    print(f"DELIVERY #2 MessageId={second.message_id} ReceiptHandle={second.receipt_handle} ReceiveCount={second.receive_count}")
    try:
        orders_table.put_item({"pk": "1042", "attempt": 2}, guard=guard)
        charges_triggered += 1
        print("WARN Attempt 2 overwrote row 1042 -> worker triggered a 2nd charge!")
    except ConditionalCheckFailedException as exc:
        print(f"BLOCKED Attempt 2 ({exc})")

    sqs.delete_message(second.receipt_handle)
    assert sqs.receive_message() is None
    print(
        f"RESULT deliveries={second.receive_count} / writes_applied={orders_table.writes_applied} "
        f"/ charges={charges_triggered} / stored={orders_table.rows['1042']}"
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--guard", choices=["on", "off"], default="on", help="Enable DynamoDB attribute_not_exists(pk)")
    args = parser.parse_args()
    return run_demo(guard=(args.guard == "on"))


if __name__ == "__main__":
    raise SystemExit(main())
