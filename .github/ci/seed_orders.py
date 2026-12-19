"""Jeu Kafka déterministe pour vérifier les fenêtres et les checkpoints en CI."""
import argparse
import json
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["before", "after"])
    args = parser.parse_args()
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    base = now - timedelta(minutes=35) if args.phase == "before" else now
    producer = KafkaProducer(bootstrap_servers="127.0.0.1:9094", acks="all")
    try:
        for index in range(12):
            city = ["Casablanca", "Rabat", "Agadir"][index % 3]
            event = {
                "order_id": f"CI-{args.phase}-{index:03}",
                "restaurant_id": f"R-{index + 1:03}",
                "customer_id": f"C-{index:05}", "city": city,
                "status": "CANCELLED" if index % 4 == 0 else "DELIVERED",
                "amount_mad": 100.0 + index,
                "items_count": 2, "distance_km": 3.0,
                "courier_id": f"L-CI-{index % 3}",
                "event_time": (base + timedelta(seconds=index)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
            record = json.dumps(event).encode()
            producer.send("orders", key=event["order_id"].encode(), value=record).get(timeout=15)
            if index == 0:
                producer.send("orders", key=event["order_id"].encode(), value=record).get(timeout=15)
        print(f"Phase {args.phase} : 13 messages, 12 clés uniques")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
