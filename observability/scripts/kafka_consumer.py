"""Simple Kafka consumer reading SAP GL events from Redpanda & pushing Prometheus metrics.

Install:
  pip install kafka-python-ng

Usage:
  python observability/scripts/kafka_consumer.py
"""

from __future__ import annotations

import json
import os
import urllib.request

from kafka import KafkaConsumer, TopicPartition

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
TOPIC = os.getenv("KAFKA_TOPIC", "sap.gl.events")
PUSHGATEWAY_URL = os.getenv("PUSHGATEWAY_URL", "http://localhost:9091")


def push_metrics(consumed: int, errors: int, job: str = "kafka_consumer") -> None:
    lines = [
        "# TYPE recon_events_consumed_total counter",
        f"recon_events_consumed_total {consumed}",
        "# TYPE recon_consumer_errors_total counter",
        f"recon_consumer_errors_total {errors}",
    ]
    payload = ("\n".join(lines) + "\n").encode("utf-8")
    url = f"{PUSHGATEWAY_URL}/metrics/job/{job}"
    req = urllib.request.Request(url, data=payload, method="PUT")
    try:
        with urllib.request.urlopen(req, timeout=5):
            pass
    except Exception as exc:
        print(f"Pushgateway warning: {exc}")


def main() -> None:
    # Avoid ConsumerCoordinator socket teardown bug on Windows + Python 3.13
    # (ValueError: Invalid file descriptor: -1) by assigning partition directly.
    consumer = KafkaConsumer(
        bootstrap_servers=BOOTSTRAP,
        auto_offset_reset="earliest",
        api_version=(2, 8, 0),
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    tp = TopicPartition(TOPIC, 0)
    consumer.assign([tp])
    consumer.seek_to_beginning(tp)
    print(f"Consuming from {TOPIC} (partition 0) on {BOOTSTRAP}. Ctrl+C to stop.")

    consumed = 0
    errors = 0
    try:
        for msg in consumer:
            try:
                event = msg.value
                # Basic validation check
                if not event.get("company_code") or not event.get("security_id"):
                    raise ValueError(f"Invalid event payload: {event}")
                consumed += 1
                print(
                    f"[offset={msg.offset}] Consumed {event['company_code']} "
                    f"{event['security_id']} {event['amount_local']} {event['local_currency']}"
                )
            except Exception as exc:
                errors += 1
                print(f"Error processing offset={msg.offset}: {exc}")
            push_metrics(consumed, errors)
    except KeyboardInterrupt:
        print(f"\nStopped. Consumed={consumed}, Errors={errors}")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
