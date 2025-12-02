import json
import os
import random
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "events")
MSGS_PER_SEC = int(os.getenv("MSGS_PER_SEC", "5"))

LANES = [
    ("L1", "BLR_FC", "MUM_DC"),
    ("L2", "BLR_FC", "DEL_DC"),
    ("L3", "CHE_FC", "HYD_DC"),
]
CARRIERS = ["CARR_A", "CARR_B", "CARR_C"]
SERVICE_LEVELS = ["STANDARD", "EXPRESS"]


def random_event(seq):
    now = datetime.now(timezone.utc)

    lane_id, origin, destination = random.choice(LANES)
    carrier = random.choice(CARRIERS)
    service_level = random.choice(SERVICE_LEVELS)

    planned_departure = now - timedelta(hours=random.randint(1, 12))
    planned_arrival = planned_departure + timedelta(hours=random.randint(12, 72))
    delay_minutes = random.choice([0, 0, 0, 15, 30, 60])
    actual_departure = planned_departure + timedelta(minutes=delay_minutes)
    actual_arrival = planned_arrival + timedelta(minutes=delay_minutes)

    status = random.choice(["CREATED", "IN_TRANSIT", "DELIVERED"])

    shipment_id = f"SHP-{seq:010d}"

    return {
        "shipment_id": shipment_id,
        "lane_id": lane_id,
        "origin_node": origin,
        "destination_node": destination,
        "carrier_id": carrier,
        "service_level": service_level,
        "planned_departure_ts": planned_departure.isoformat(),
        "planned_arrival_ts": planned_arrival.isoformat(),
        "actual_departure_ts": actual_departure.isoformat(),
        "actual_arrival_ts": actual_arrival.isoformat(),
        "status": status,
        "event_ts": now.isoformat(),
        "quantity_cases": random.randint(1, 200),
        "transport_cost": round(random.uniform(1000, 10000), 2),
    }


def create_producer_with_retry():
    attempt = 0
    while True:
        attempt += 1
        try:
            print(f"[PRODUCER] Creating KafkaProducer (attempt {attempt}) to {BOOTSTRAP_SERVERS}")
            p = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda v: str(v).encode("utf-8") if v is not None else None,
            )
            print("[PRODUCER] KafkaProducer created successfully")
            return p
        except NoBrokersAvailable as e:
            print(f"[PRODUCER] No brokers available yet: {e}. Retrying in 5s...")
            time.sleep(5)


def main():
    producer = create_producer_with_retry()
    seq = 1
    while True:
        for _ in range(MSGS_PER_SEC):
            event = random_event(seq)
            key = event["shipment_id"]
            producer.send(TOPIC, key=key, value=event)
            seq += 1
        producer.flush()
        print(f"[PRODUCER] Sent batch, seq={seq}")
        time.sleep(1)


if __name__ == "__main__":
    main()
