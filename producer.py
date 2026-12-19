#!/usr/bin/env python3
"""
Générateur de commandes multi-mode (producer.py).
Simule le flux de commandes avec :
- 5% d'événements en retard (jusqu'à 15 minutes, simulant un livreur hors réseau)
- 2% de doublons (même order_id et même status)
Modes :
- --mode file --n 50000 : génère le fichier orders_history.jsonl
- --mode kafka --rate 20 : publie dans le topic Kafka 'orders' à 20 événements/s
"""
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

CITIES = ["Casablanca", "Rabat", "Marrakech", "Tanger", "Fes", "Agadir"]
STATUSES = ["CREATED", "PICKED_UP", "DELIVERED", "CANCELLED"]
# Poids de probabilité réalistes : la majorité des commandes finissent livrées
STATUS_WEIGHTS = [0.08, 0.12, 0.72, 0.08]

def generate_event(order_idx, base_time=None, restaurant_ids=None):
    if base_time is None:
        now = datetime.now(timezone.utc)
    else:
        now = base_time

    # Simulation d'un retard pour 5% des événements (jusqu'à 15 min de retard)
    is_delayed = random.random() < 0.05
    if is_delayed:
        delay_minutes = random.uniform(1.0, 15.0)
        event_timestamp = now - timedelta(minutes=delay_minutes)
    else:
        # Distribution chronologique normale avec petit jitter
        event_timestamp = now + timedelta(seconds=random.uniform(-5, 5))

    city = random.choice(CITIES)
    city_code = city[:3].upper()
    
    if restaurant_ids:
        restaurant_id = random.choice(restaurant_ids)
    else:
        restaurant_id = f"R-{random.randint(1, 200):03d}"

    customer_id = f"C-{random.randint(1000, 99999):05d}"
    courier_id = f"L-{city_code}-{random.randint(1, 30):02d}"
    order_id = f"ORD-{order_idx:07d}"
    status = random.choices(STATUSES, weights=STATUS_WEIGHTS)[0]
    
    # Montant réaliste en Dirhams (MAD) : 40.0 à 450.0 MAD
    items_count = random.randint(1, 8)
    base_price_per_item = random.uniform(25.0, 65.0)
    amount_mad = round(items_count * base_price_per_item + random.uniform(10.0, 30.0), 2)
    
    # Distance de livraison : 0.5 à 12.0 km
    distance_km = round(random.uniform(0.5, 12.0), 2)

    event = {
        "order_id": order_id,
        "restaurant_id": restaurant_id,
        "customer_id": customer_id,
        "city": city,
        "status": status,
        "amount_mad": amount_mad,
        "items_count": items_count,
        "distance_km": distance_km,
        "courier_id": courier_id,
        "event_time": event_timestamp.strftime("%Y-%m-%dT%H:%M:%SZ")
    }
    return event

def load_restaurant_ids(restaurants_file="restaurants.json"):
    ids = []
    try:
        with open(restaurants_file, "r", encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    doc = json.loads(line)
                    ids.append(doc["restaurant_id"])
    except Exception:
        pass
    return ids if ids else [f"R-{i:03d}" for i in range(1, 201)]

def run_file_mode(n_events, output_path="orders_history.jsonl", restaurants_file="restaurants.json"):
    print(f"[*] Démarrage de la génération de {n_events} commandes vers {output_path}...")
    restaurant_ids = load_restaurant_ids(restaurants_file)
    
    # Base temporelle pour étaler l'historique sur 7 jours
    base_start = datetime.now(timezone.utc) - timedelta(days=7)
    delta_seconds_per_order = (7 * 24 * 3600) / n_events

    events_written = 0
    duplicates_count = 0
    delayed_count = 0

    recent_buffer = []  # Pour générer ~2% de doublons

    with open(output_path, "w", encoding="utf-8") as f:
        for idx in range(1, n_events + 1):
            curr_time = base_start + timedelta(seconds=idx * delta_seconds_per_order)
            event = generate_event(idx, base_time=curr_time, restaurant_ids=restaurant_ids)
            
            f.write(json.dumps(event) + "\n")
            events_written += 1
            recent_buffer.append(event)
            if len(recent_buffer) > 200:
                recent_buffer.pop(0)

            # 2% de doublons (même order_id et même status)
            if random.random() < 0.02 and recent_buffer:
                dup_event = random.choice(recent_buffer).copy()
                f.write(json.dumps(dup_event) + "\n")
                events_written += 1
                duplicates_count += 1

    print(f"[OK] Génération terminée avec succès !")
    print(f"     - Total événements écrits : {events_written}")
    print(f"     - Doublons simulés (~2%)  : {duplicates_count}")
    print(f"     - Fichier de sortie       : {output_path}")

def run_kafka_mode(rate, topic="orders", bootstrap_servers="127.0.0.1:9094", restaurants_file="restaurants.json"):
    print(f"[*] Mode Kafka activé. Taux = {rate} msg/s vers topic '{topic}' ({bootstrap_servers})")
    restaurant_ids = load_restaurant_ids(restaurants_file)
    
    try:
        from kafka import KafkaProducer
    except ImportError:
        print("[!] Le module 'kafka-python' n'est pas installé. Tentative d'import kafka...")
        raise ImportError("Veuillez installer kafka-python : pip install kafka-python")

    if rate <= 0:
        raise ValueError("Le débit Kafka doit être strictement positif.")

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        acks="all",
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None
    )

    idx = 1
    recent_buffer = []
    interval = 1.0 / rate
    run_id = uuid.uuid4().hex

    print("[*] Envoi en cours... Appuyez sur Ctrl+C pour arrêter.")
    try:
        while True:
            t0 = time.time()
            # Un message par itération, doublons compris dans le débit.
            if random.random() < 0.02 and recent_buffer:
                event = random.choice(recent_buffer).copy()
            else:
                event = generate_event(idx, restaurant_ids=restaurant_ids)
                event["order_id"] = f"ORD-{run_id}-{idx:07d}"
                recent_buffer.append(event)
                if len(recent_buffer) > 100:
                    recent_buffer.pop(0)
                idx += 1

            producer.send(topic, key=event["order_id"], value=event).get(timeout=10)
            elapsed = time.time() - t0
            sleep_time = interval - elapsed
            if sleep_time > 0:
                time.sleep(sleep_time)

    except KeyboardInterrupt:
        print("\n[*] Arrêt du producteur Kafka demandé.")
    finally:
        producer.flush()
        producer.close()
        print("[OK] Producteur Kafka fermé proprement.")

def main():
    parser = argparse.ArgumentParser(description="Générateur de commandes multi-tenant pour le projet Big Data")
    parser.add_argument("--mode", choices=["file", "kafka"], default="file", help="Mode de fonctionnement (file ou kafka)")
    parser.add_argument("--n", type=int, default=50000, help="Nombre de commandes pour le mode file (défaut: 50000)")
    parser.add_argument("--rate", type=int, default=20, help="Taux de messages par seconde pour le mode kafka (défaut: 20)")
    parser.add_argument("--output", type=str, default="orders_history.jsonl", help="Fichier de sortie en mode file")
    parser.add_argument("--restaurants", type=str, default="restaurants.json", help="Chemin du référentiel restaurants.json")
    parser.add_argument("--topic", type=str, default="orders", help="Topic Kafka")
    parser.add_argument("--bootstrap-servers", type=str, default="127.0.0.1:9094", help="Adresses des serveurs Kafka")

    args = parser.parse_args()

    if args.mode == "file":
        run_file_mode(args.n, args.output, args.restaurants)
    elif args.mode == "kafka":
        run_kafka_mode(args.rate, args.topic, args.bootstrap_servers, args.restaurants)

if __name__ == "__main__":
    main()
