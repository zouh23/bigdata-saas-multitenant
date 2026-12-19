#!/usr/bin/env python3
"""Vérification reproductible des quatre requêtes avec un événement tardif."""
import argparse
import json
import tempfile
import uuid
from pathlib import Path

from partie4_streaming import create_spark, read_orders, start_queries


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", help="Tester via un broker Kafka réel")
    parser.add_argument("--topic", default=f"orders_partie4_test_{uuid.uuid4().hex[:8]}", help="Nouveau topic de test")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="partie4-") as directory:
        root = Path(directory)
        source = root / "input"
        source.mkdir()
        lake = root / "lake"
        spark = create_spark("local[2]", str(lake), "http://localhost:9000")
        queries = []
        producer = None
        try:
            if args.bootstrap_servers:
                from kafka import KafkaProducer
                from kafka.admin import KafkaAdminClient, NewTopic

                with KafkaAdminClient(bootstrap_servers=args.bootstrap_servers) as admin:
                    # Un topic propre évite que des tests précédents faussent les comptages.
                    admin.create_topics([NewTopic(args.topic, num_partitions=3, replication_factor=1)])
                producer = KafkaProducer(bootstrap_servers=args.bootstrap_servers, acks="all")

            print(f"Spark {spark.version} | {spark.sparkContext.master}", flush=True)
            raw = read_orders(spark, args.bootstrap_servers, args.topic,
                              None if producer else str(source))
            queries = start_queries(raw, str(lake), "5 seconds")

            for index, event_time in enumerate(("12:00:00", "12:30:00", "12:31:00", "12:16:00")):
                event = {
                    "order_id": f"TEST-{index}", "restaurant_id": "R-001",
                    "customer_id": "C-001", "city": "Casablanca", "status": "DELIVERED",
                    "amount_mad": 100.0, "items_count": 2, "distance_km": 3.0,
                    "courier_id": "L-CAS-01", "event_time": f"2026-12-18T{event_time}Z",
                }
                message = json.dumps(event)
                if producer:
                    metadata = producer.send(args.topic, key=event["order_id"].encode(),
                                             value=message.encode()).get(timeout=15)
                    print(f"Kafka partition={metadata.partition}, offset={metadata.offset}", flush=True)
                else:
                    (source / f"batch-{index}.json").write_text(message + "\n", encoding="utf-8")

                for query in queries:
                    query.processAllAvailable()
                print(f"LOT {index} | event_time={event['event_time']}", flush=True)
                for query in queries:
                    progress = [p for p in query.recentProgress if p["numInputRows"]]
                    if progress:
                        latest = progress[-1]
                        print(query.name, "batch", latest["batchId"], "rows", latest["numInputRows"],
                              "eventTime", latest.get("eventTime"), "state", latest.get("stateOperators"),
                              flush=True)

            assert any(operator.get("numRowsDroppedByWatermark", 0) > 0
                       for progress in queries[-1].recentProgress
                       for operator in progress.get("stateOperators", [])), "Aucun rejet par watermark"

            for query in queries:
                query.stop()
            queries.clear()
            actual = [json.loads(line) for part in (lake / "bronze" / "orders_raw").glob("part-*")
                      for line in part.read_text(encoding="utf-8").splitlines()]
            assert sorted(event["order_id"] for event in actual) == [f"TEST-{i}" for i in range(4)]
            print("VALIDATION : 4 événements Bronze, rejet tardif confirmé dans la fenêtre.", flush=True)
        finally:
            for query in queries:
                query.stop()
            if producer:
                producer.close()
            spark.stop()


if __name__ == "__main__":
    main()
