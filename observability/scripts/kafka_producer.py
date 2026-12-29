"""Simple Kafka producer streaming simulated SAP GL events into Redpanda.

Install:
  pip install kafka-python-ng

Usage:
  python observability/scripts/kafka_producer.py
"""

from __future__ import annotations

import json
import os
import random
import time
import urllib.request
from datetime import datetime, timezone

from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
TOPIC = os.getenv("KAFKA_TOPIC", "sap.gl.events")
PUSHGATEWAY_URL = os.getenv("PUSHGATEWAY_URL", "http://localhost:9091")

COMPANIES = [("CA01", "CAD"), ("US01", "USD"), ("EU01", "EUR"), ("UK01", "GBP")]
SECURITIES = ["SEC_RY", "SEC_ENB", "SEC_MSFT", "SEC_ASML_US", "SEC_BUND10Y", "SEC_SHEL"]


def push_counter(metric_name: str, value: int, job: str = "kafka_producer") -> None:
    payload = f"# TYPE {metric_name} counter\n{metric_name} {value}\n".encode("utf-8")
    url = f"{PUSHGATEWAY_URL}/metrics/job/{job}"
    req = urllib.request.Request(url, data=payload, method="PUT")
    try:
        with urllib.request.urlopen(req, timeout=5):
            pass
    except Exception as exc:
        print(f"Pushgateway warning: {exc}")


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    print(f"Producing to {TOPIC} on {BOOTSTRAP}. Ctrl+C to stop.")

    sent = 0
    try:
        while True:
            company_code, func_ccy = random.choice(COMPANIES)
            event = {
                "ingest_run_id": f"kafka_sap_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}",
                "event_ts": datetime.now(timezone.utc).isoformat(),
                "source_system": "SAP_ECC_STREAM",
                "company_code": company_code,
                "security_id": random.choice(SECURITIES),
                "debit_credit_ind": random.choice(["S", "H"]),
                "local_currency": func_ccy,
                "amount_local": round(random.uniform(100.0, 25000.0), 2),
                "functional_currency": func_ccy,
                "group_currency": "CAD",
            }
            producer.send(TOPIC, value=event)
            producer.flush()
            sent += 1
            print(f"[{sent}] Sent {event['company_code']} {event['security_id']} {event['debit_credit_ind']} {event['amount_local']} {event['local_currency']}")
            push_counter("recon_events_produced_total", sent)
            time.sleep(2)
    except KeyboardInterrupt:
        print(f"\nStopped after sending {sent} events.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
