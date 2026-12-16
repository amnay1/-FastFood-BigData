#!/usr/bin/env python3
"""
Générateur d'événements FastFood.ma (implémentation de remplacement conforme au cahier des charges
Projet_EcosystemeBigData2.pdf, les fichiers originaux du professeur n'étant pas fournis).

Modes supportés :
  - python producer.py --mode file --n 50000
  - python producer.py --mode kafka --rate 20
"""
import argparse
from collections import deque
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import random
import signal
import sys
import time

ROOT_DIR = Path(__file__).resolve().parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from scripts.generate_restaurants import generate_restaurants

CITY_PREFIX = {
    "Casablanca": "CAS",
    "Rabat": "RAB",
    "Marrakech": "MAR",
    "Tanger": "TAN",
}

COURIERS_PER_CITY = {
    "Casablanca": [f"L-CAS-{i:02d}" for i in range(1, 36)],
    "Rabat": [f"L-RAB-{i:02d}" for i in range(1, 26)],
    "Marrakech": [f"L-MAR-{i:02d}" for i in range(1, 21)],
    "Tanger": [f"L-TAN-{i:02d}" for i in range(1, 16)],
}

# Répartition réaliste des clients par ville (3000 clients au total pour un graphe dense et réaliste)
CITY_CUSTOMER_RANGES = {
    "Casablanca": (1, 1150),
    "Rabat": (1151, 1950),
    "Marrakech": (1951, 2550),
    "Tanger": (2551, 3000),
}

BASE_PRICE_BY_CATEGORY = {
    "pizza": (65.0, 180.0),
    "tacos": (45.0, 120.0),
    "sushi": (110.0, 320.0),
    "marocain": (70.0, 220.0),
    "burger": (55.0, 150.0),
    "oriental": (60.0, 190.0),
}

RUNNING = True


def _handle_signal(signum, frame):
    global RUNNING
    RUNNING = False


def load_or_create_restaurants(path: str) -> list[dict]:
    p = Path(path)
    if not p.exists():
        print(f"[producer] {path} absent — génération automatique du référentiel (200 restaurants)...")
        return generate_restaurants(path)
    restaurants = []
    with p.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                restaurants.append(json.loads(line))
    return restaurants


def build_weighted_restaurants(restaurants: list[dict], rng: random.Random) -> tuple[list[dict], list[float]]:
    """Attribue des poids de popularité (loi type Zipf) afin d'obtenir des classements réalistes."""
    weights = []
    for idx, _ in enumerate(restaurants):
        # Quelques restaurants très populaires + longue traîne
        rank = (idx * 7 + 3) % len(restaurants) + 1
        weights.append(1.0 / (rank ** 0.65))
    return restaurants, weights


def pick_customer_for_city(city: str, rng: random.Random) -> str:
    low, high = CITY_CUSTOMER_RANGES[city]
    # 92% des commandes viennent des clients de la même ville, 8% de visiteurs inter-villes
    if rng.random() < 0.92:
        cid = rng.randint(low, high)
    else:
        cid = rng.randint(1, 3000)
    return f"C-{cid:05d}"


def choose_lifecycle(rng: random.Random) -> list[str]:
    r = rng.random()
    if r < 0.72:
        return ["CREATED", "PICKED_UP", "DELIVERED"]
    if r < 0.84:
        return ["CREATED", "CANCELLED"]
    if r < 0.90:
        return ["CREATED", "PICKED_UP", "CANCELLED"]
    if r < 0.96:
        return ["CREATED", "PICKED_UP"]
    return ["CREATED"]


def format_iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def create_order_events(
    order_seq: int,
    base_time: datetime,
    restaurants: list[dict],
    rest_weights: list[float],
    rng: random.Random,
    allow_late: bool = True,
) -> list[tuple[dict, bool]]:
    """
    Génère la séquence cohérente d'événements pour une commande.
    Retourne une liste de tuples (event_dict, is_late).
    """
    rest = rng.choices(restaurants, weights=rest_weights, k=1)[0]
    city = rest["city"]
    category = rest["category"]
    low_p, high_p = BASE_PRICE_BY_CATEGORY[category]
    items_count = rng.randint(1, 6)
    unit_factor = 0.7 + 0.25 * items_count
    amount_mad = round(rng.uniform(low_p, high_p) * unit_factor / 1.4, 2)
    distance_km = round(rng.triangular(0.5, 11.5, 3.6), 2)
    courier_id = rng.choice(COURIERS_PER_CITY[city])
    customer_id = pick_customer_for_city(city, rng)
    order_id = f"ORD-{order_seq:07d}"

    lifecycle = choose_lifecycle(rng)
    events = []
    t = base_time
    for step_idx, status in enumerate(lifecycle):
        if step_idx == 1:
            t = t + timedelta(minutes=rng.randint(3, 12))
        elif step_idx == 2:
            t = t + timedelta(minutes=rng.randint(6, 22))

        event_dt = t
        is_late = False
        if allow_late and rng.random() < 0.05:
            # ~5% d'événements en retard jusqu'à 15 minutes (dont une part > 10 min pour tester le watermark)
            delay_seconds = rng.randint(60, 900)
            event_dt = event_dt - timedelta(seconds=delay_seconds)
            is_late = True

        evt = {
            "order_id": order_id,
            "restaurant_id": rest["restaurant_id"],
            "customer_id": customer_id,
            "city": city,
            "status": status,
            "amount_mad": amount_mad,
            "items_count": items_count,
            "distance_km": distance_km,
            "courier_id": courier_id,
            "event_time": format_iso_utc(event_dt),
        }
        events.append((evt, is_late))
    return events


def run_file_mode(n_events: int, output_path: str, restaurants_path: str, seed: int) -> None:
    rng = random.Random(seed)
    restaurants = load_or_create_restaurants(restaurants_path)
    restaurants, weights = build_weighted_restaurants(restaurants, rng)

    # Étalement réaliste sur les 7 derniers jours jusqu'à une date de référence stable
    end_dt = datetime(2026, 11, 15, 23, 0, 0, tzinfo=timezone.utc)
    start_dt = end_dt - timedelta(days=7)

    pool: list[tuple[datetime, dict, bool]] = []
    order_seq = 1
    dup_count = 0
    late_count = 0

    while len(pool) < n_events:
        # Choix d'une heure réaliste (pics déjeuner 12h-15h et dîner 19h-23h)
        day_offset = rng.randint(0, 6)
        hour = rng.choices(
            list(range(24)),
            weights=[1, 1, 1, 1, 1, 1, 1, 2, 3, 4, 5, 8, 12, 12, 9, 6, 5, 6, 9, 13, 14, 12, 8, 4],
            k=1,
        )[0]
        minute = rng.randint(0, 59)
        second = rng.randint(0, 59)
        base_dt = start_dt + timedelta(days=day_offset, hours=hour, minutes=minute, seconds=second)

        order_evts = create_order_events(order_seq, base_dt, restaurants, weights, rng, allow_late=True)
        order_seq += 1

        for idx, (evt, is_late) in enumerate(order_evts):
            if len(pool) >= n_events:
                break
            emit_dt = datetime.strptime(evt["event_time"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
            if is_late:
                # L'événement arrive plus tard que son event_time dans le flux
                emit_dt = emit_dt + timedelta(minutes=rng.randint(2, 15))
                late_count += 1
            pool.append((emit_dt, evt, is_late))

            # ~2% de doublons (même order_id et même status)
            if len(pool) < n_events and rng.random() < 0.02:
                pool.append((emit_dt + timedelta(seconds=rng.randint(5, 90)), dict(evt), is_late))
                dup_count += 1

    # Tri par ordre d'arrivée (émission) pour simuler fidèlement des arrivées hors-ordre (late events)
    pool.sort(key=lambda x: x[0])

    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8", newline="\n") as f:
        for _, evt, _ in pool[:n_events]:
            f.write(json.dumps(evt, ensure_ascii=False) + "\n")

    print(
        f"[producer:file] {min(len(pool), n_events)} événements écrits dans {output_path} "
        f"(commandes={order_seq - 1}, retards~={late_count}, doublons~={dup_count})"
    )


def run_kafka_mode(
    rate: float,
    bootstrap_servers: str,
    topic: str,
    restaurants_path: str,
    seed: int,
    duration_seconds: int = 0,
    max_events: int = 0,
) -> None:
    from kafka import KafkaProducer

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    rng = random.Random(seed if seed != 42 else int(time.time()))
    restaurants = load_or_create_restaurants(restaurants_path)
    restaurants, weights = build_weighted_restaurants(restaurants, rng)

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        linger_ms=20,
    )

    print(
        f"[producer:kafka] Démarré -> topic='{topic}', brokers='{bootstrap_servers}', "
        f"rate={rate} msg/s (implémentation de remplacement conforme au PDF)"
    )

    # File d'attente d'événements en cours de vie pour simuler des transitions temps réel cohérentes
    pending_queue: deque[tuple[float, dict]] = deque()
    recent_sent: deque[dict] = deque(maxlen=200)
    order_seq = int(time.time() * 10) % 900000 + 100000
    sent_count = 0
    late_count = 0
    dup_count = 0
    start_ts = time.monotonic()
    interval = 1.0 / max(rate, 0.1)

    try:
        while RUNNING:
            now_mono = time.monotonic()
            if duration_seconds > 0 and (now_mono - start_ts) >= duration_seconds:
                break
            if max_events > 0 and sent_count >= max_events:
                break

            loop_start = time.monotonic()
            now_utc = datetime.now(timezone.utc)

            # Créer de nouvelles commandes si le buffer est faible
            if len(pending_queue) < 50:
                rest = rng.choices(restaurants, weights=weights, k=1)[0]
                city = rest["city"]
                low_p, high_p = BASE_PRICE_BY_CATEGORY[rest["category"]]
                items_count = rng.randint(1, 6)
                amount_mad = round(rng.uniform(low_p, high_p) * (0.7 + 0.25 * items_count) / 1.4, 2)
                distance_km = round(rng.triangular(0.5, 11.5, 3.6), 2)
                courier_id = rng.choice(COURIERS_PER_CITY[city])
                customer_id = pick_customer_for_city(city, rng)
                order_id = f"ORD-{order_seq:07d}"
                order_seq += 1

                lifecycle = choose_lifecycle(rng)
                for step_idx, status in enumerate(lifecycle):
                    evt = {
                        "order_id": order_id,
                        "restaurant_id": rest["restaurant_id"],
                        "customer_id": customer_id,
                        "city": city,
                        "status": status,
                        "amount_mad": amount_mad,
                        "items_count": items_count,
                        "distance_km": distance_km,
                        "courier_id": courier_id,
                        "event_time": "",  # rempli au moment de l'envoi
                    }
                    # Délai court (1-6s) entre transitions pour observer tout le cycle en live
                    ready_at = now_mono + step_idx * rng.uniform(1.0, 5.0)
                    pending_queue.append((ready_at, evt))

            # Décider si on envoie un doublon (~2%) ou un nouvel événement prêt
            evt_to_send = None
            tag = "OK"

            if recent_sent and rng.random() < 0.02:
                evt_to_send = dict(rng.choice(list(recent_sent)))
                dup_count += 1
                tag = "DUP"
            else:
                # Chercher un événement prêt
                for _ in range(len(pending_queue)):
                    ready_at, candidate = pending_queue[0]
                    if ready_at <= now_mono:
                        pending_queue.popleft()
                        evt_dt = now_utc
                        if rng.random() < 0.05:
                            # ~5% d'événements en retard jusqu'à 15 minutes
                            delay_sec = rng.randint(60, 900)
                            evt_dt = now_utc - timedelta(seconds=delay_sec)
                            late_count += 1
                            tag = f"LATE -{delay_sec // 60}m{delay_sec % 60:02d}s"
                        candidate["event_time"] = format_iso_utc(evt_dt)
                        evt_to_send = candidate
                        recent_sent.append(dict(candidate))
                        break
                    else:
                        pending_queue.rotate(-1)

                if evt_to_send is None and pending_queue:
                    _, evt_to_send = pending_queue.popleft()
                    evt_to_send["event_time"] = format_iso_utc(now_utc)
                    recent_sent.append(dict(evt_to_send))

            if evt_to_send is not None:
                producer.send(topic, key=evt_to_send["city"], value=evt_to_send)
                sent_count += 1
                if tag != "OK" or sent_count % 50 == 0:
                    print(
                        f"[producer:kafka] #{sent_count} [{tag}] order_id={evt_to_send['order_id']} "
                        f"status={evt_to_send['status']} city={evt_to_send['city']} "
                        f"event_time={evt_to_send['event_time']} (late={late_count}, dup={dup_count})",
                        flush=True,
                    )

            elapsed = time.monotonic() - loop_start
            if elapsed < interval:
                time.sleep(interval - elapsed)
    finally:
        producer.flush(timeout=5)
        producer.close(timeout=5)
        print(
            f"[producer:kafka] Arrêt propre. Total envoyés={sent_count}, retards={late_count}, doublons={dup_count}",
            flush=True,
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Producteur FastFood.ma (mode fichier ou Kafka)")
    parser.add_argument("--mode", choices=["file", "kafka"], required=True, help="Mode d'exécution: file ou kafka")
    parser.add_argument("--n", type=int, default=50000, help="Nombre d'événements en mode file (défaut: 50000)")
    parser.add_argument("--output", default="data/orders_history.jsonl", help="Chemin de sortie en mode file")
    parser.add_argument("--restaurants", default="data/restaurants.json", help="Chemin vers restaurants.json")
    parser.add_argument("--rate", type=float, default=20.0, help="Débit en événements/sec en mode kafka (défaut: 20)")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        help="Brokers Kafka (défaut: kafka:9092)",
    )
    parser.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", "orders"), help="Topic Kafka (défaut: orders)")
    parser.add_argument("--duration", type=int, default=0, help="Durée max en secondes pour le mode kafka (0 = infini)")
    parser.add_argument("--max-events", type=int, default=0, help="Nombre max d'événements en mode kafka (0 = infini)")
    parser.add_argument("--seed", type=int, default=42, help="Graine aléatoire")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    if args.mode == "file":
        run_file_mode(args.n, args.output, args.restaurants, args.seed)
    else:
        run_kafka_mode(
            rate=args.rate,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
            restaurants_path=args.restaurants,
            seed=args.seed,
            duration_seconds=args.duration,
            max_events=args.max_events,
        )
