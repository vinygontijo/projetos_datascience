"""Synthetic USD inputs. Evaluation labels never enter the stream."""

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

START = datetime(2026, 1, 5, 12, tzinfo=timezone.utc)
# Device, ground truth, declined card tokens, seconds of first decline and approval.
CASES = [
    ("burst", True, "ABC", 10, 90),
    ("repeat", True, "ABCD", 20, 85),
    ("family", False, "ABC", 30, 95),
    ("kiosk", False, "AB", 35, 120),
    ("quick", True, "AB", 40, 125),
    ("reverse", False, "ABC", 140, 130),
    ("retry", False, "AAAA", 50, 155),
    ("boundary", True, "ABC", 280, 301),
]


def event(device, event_id, card, second, status, cents):
    return dict(device_id=device, event_id=event_id, card_token=f"{device}-{card}",
                event_time=(START + timedelta(seconds=second)).isoformat(),
                status=status, amount_cents=cents)


def payments():
    for device, _, cards, start, end in CASES:
        # Deliver the purchase first to exercise out-of-order event processing.
        yield event(device, device + "-buy", "Z", end, "approved", 30000)
        for i, card in enumerate(cards):
            decline = event(device, f"{device}-{i}", card, start + i, "declined", 500)
            yield decline
            if i == 0:
                yield decline.copy()  # Duplicate delivery
    # Advance the demo watermark past 12:10 UTC. This device has no qualifying purchase.
    yield event("later", "later-buy", "Y", 780, "approved", 800)


def write_fixture(root):
    folder = root / "input"
    folder.mkdir(exist_ok=True, parents=True)
    with (folder / "payments.jsonl").open("x", encoding="utf-8") as file:
        for payment in payments():
            print(json.dumps(payment), file=file)


def publish(brokers):
    from kafka import KafkaProducer
    from detector import TOPIC
    producer = KafkaProducer(bootstrap_servers=brokers, acks="all")
    try:
        for p in payments():
            producer.send(TOPIC, key=p["device_id"].encode(), value=json.dumps(p).encode()).get(timeout=30)
    finally:
        producer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path("run"))
    parser.add_argument("--brokers")
    args = parser.parse_args()
    if args.brokers:
        publish(args.brokers)
    else:
        write_fixture(args.root)
