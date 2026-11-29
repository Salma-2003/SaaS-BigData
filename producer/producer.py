#!/usr/bin/env python3
"""
producer.py — générateur d'événements `orders` (livraison de repas).

Deux modes :
  --mode file   génère un historique JSON Lines (Parties 2 et 3)
                  python producer/producer.py --mode file --n 50000
                -> data/orders_history.jsonl  (+ data/restaurants.json s'il n'existe pas)
  --mode kafka  publie en continu dans le topic `orders` (Parties 4 et 5)
                  python producer/producer.py --mode kafka --rate 20

Cas réels simulés :
  * ~5 % d'événements EN RETARD (event_time antérieur de 1 à 15 min : livreur hors réseau)
  * ~2 % de DOUBLONS (même order_id et même status, message identique)

Le jeu de données est reproductible (--seed, --start, --days).
Aucune dépendance en mode file ; le mode kafka nécessite `pip install kafka-python`.
"""
import argparse
import heapq
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone

CITIES = {  # ville: (code livreur, latitude, longitude, poids)
    "Casablanca": ("CAS", 33.5731, -7.5898, 0.35),
    "Rabat": ("RAB", 34.0209, -6.8416, 0.20),
    "Marrakech": ("MAR", 31.6295, -7.9811, 0.15),
    "Tanger": ("TAN", 35.7595, -5.8340, 0.12),
    "Fès": ("FES", 34.0331, -5.0003, 0.10),
    "Agadir": ("AGA", 30.4278, -9.5981, 0.08),
}
CATEGORIES = ["pizza", "tacos", "sushi", "marocain", "burger", "sandwich", "asiatique", "healthy"]
NAME_PARTS = ["Chez", "Le", "La", "Dar", "Riad", "Bab", "Café", "Maison", "Villa", "Palais"]
NAME_ENDS = ["Atlas", "Médina", "Océan", "Soleil", "Jardin", "Étoile", "Corniche", "Kasbah", "Oasis", "Palmier"]

LATE_RATE, DUP_RATE = 0.05, 0.02
PATHS = [
    (["CREATED", "PICKED_UP", "DELIVERED"], 0.82),
    (["CREATED", "CANCELLED"], 0.10),
    (["CREATED", "PICKED_UP", "CANCELLED"], 0.08),
]


def iso(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


# ───────────────────────── référentiel restaurants ─────────────────────────
def build_restaurants(rng: random.Random, n: int = 200):
    cities, weights = list(CITIES), [CITIES[c][3] for c in CITIES]
    rows = []
    for i in range(1, n + 1):
        city = rng.choices(cities, weights)[0]
        _, lat, lon, _ = CITIES[city]
        cat = rng.choice(CATEGORIES)
        rows.append({
            "restaurant_id": f"R-{i:03d}",
            "name": f"{rng.choice(NAME_PARTS)} {rng.choice(NAME_ENDS)} {cat.capitalize()}",
            "city": city,
            "category": cat,
            "latitude": round(lat + rng.uniform(-0.05, 0.05), 5),
            "longitude": round(lon + rng.uniform(-0.05, 0.05), 5),
        })
    return rows


def ensure_restaurants(path: str, seed: int):
    """Charge restaurants.json (JSON Lines) ou le génère (200 lignes) s'il est absent."""
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            return [json.loads(line) for line in f if line.strip()]
    rows = build_restaurants(random.Random(seed))
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    print(f"[producer] référentiel généré : {path} ({len(rows)} restaurants)", file=sys.stderr)
    return rows


# ───────────────────────── cycle de vie d'une commande ─────────────────────────
def new_order(rng: random.Random, order_no: int, restaurants):
    rest = rng.choice(restaurants)
    code = CITIES[rest["city"]][0]
    return {
        "order_id": f"ORD-{order_no:07d}",
        "restaurant_id": rest["restaurant_id"],
        "customer_id": f"C-{rng.randint(1, 20000):05d}",
        "city": rest["city"],
        "amount_mad": round(min(400.0, max(25.0, rng.gauss(110, 45))), 2),
        "items_count": rng.randint(1, 6),
        "distance_km": round(rng.uniform(0.3, 9.0), 1),
        "courier_id": f"L-{code}-{rng.randint(1, 20):02d}",
    }


def pick_path(rng: random.Random):
    return rng.choices([p for p, _ in PATHS], [w for _, w in PATHS])[0]


def perturb(rng: random.Random, event: dict):
    """Applique retard (5 %) et doublon (2 %). Retourne la liste des messages à émettre."""
    if rng.random() < LATE_RATE:
        t = datetime.strptime(event["event_time"], "%Y-%m-%dT%H:%M:%SZ")
        event = {**event, "event_time": iso(t - timedelta(seconds=rng.randint(60, 900)))}
    out = [event]
    if rng.random() < DUP_RATE:
        out.append(dict(event))
    return out


# ───────────────────────── mode file ─────────────────────────
def run_file(args, restaurants):
    rng = random.Random(args.seed)
    start = datetime.strptime(args.start, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    horizon = args.days * 86400
    stream = []  # (instant d'arrivée, rang, message)
    order_no, rank = 0, 0
    while len(stream) < int(args.n * 1.05):
        order_no += 1
        order = new_order(rng, order_no, restaurants)
        t = start + timedelta(seconds=rng.uniform(0, horizon))
        for status in pick_path(rng):
            base = {**order, "status": status, "event_time": iso(t)}
            arrival = t
            for msg in perturb(rng, base):
                rank += 1
                stream.append((arrival, rank, msg))
            t += timedelta(seconds=rng.randint(60, 900))
    stream.sort(key=lambda x: (x[0], x[1]))          # ordre d'ARRIVÉE (≠ ordre event_time)
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as f:
        for _, _, msg in stream[: args.n]:
            f.write(json.dumps(msg, ensure_ascii=False) + "\n")
    print(f"[producer] {min(args.n, len(stream))} événements écrits dans {args.out}", file=sys.stderr)


# ───────────────────────── mode kafka ─────────────────────────
def run_kafka(args, restaurants):
    try:
        from kafka import KafkaProducer
    except ImportError:
        sys.exit("kafka-python manquant : pip install kafka-python")
    rng = random.Random(args.seed)
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),            # clé = order_id -> même partition
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )
    pending, seq, order_no, sent = [], 0, 0, 0                 # pending : tas (échéance, seq, événement)
    period, next_tick = 1.0 / args.rate, time.time()
    print(f"[producer] -> {args.bootstrap} topic={args.topic} rate={args.rate}/s (Ctrl-C pour arrêter)",
          file=sys.stderr)
    try:
        while args.n == 0 or sent < args.n:
            now = time.time()
            if pending and pending[0][0] <= now:
                _, _, event = heapq.heappop(pending)
            else:
                order_no += 1
                order = new_order(rng, order_no, restaurants)
                t = now
                statuses = pick_path(rng)
                for st in statuses[1:]:                        # étapes suivantes, temps compressé (5-40 s)
                    t += rng.uniform(5, 40)
                    seq += 1
                    heapq.heappush(pending, (t, seq, {**order, "status": st}))
                event = {**order, "status": statuses[0]}
            event = {**event, "event_time": iso(datetime.now(timezone.utc))}
            for msg in perturb(rng, event):
                producer.send(args.topic, key=msg["order_id"], value=msg)
                sent += 1
            if sent % (args.rate * 5) < 2:
                print(f"[producer] {sent} événements envoyés", file=sys.stderr)
            next_tick += period
            time.sleep(max(0.0, next_tick - time.time()))
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()
        print(f"[producer] arrêt — {sent} événements envoyés", file=sys.stderr)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["file", "kafka"], required=True)
    ap.add_argument("--n", type=int, default=None, help="nb d'événements (file: 50000 par défaut ; kafka: 0 = infini)")
    ap.add_argument("--rate", type=int, default=20, help="événements/seconde (mode kafka)")
    ap.add_argument("--out", default="data/orders_history.jsonl")
    ap.add_argument("--restaurants", default="data/restaurants.json")
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:29092"))
    ap.add_argument("--topic", default="orders")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--start", default="2026-11-01T00:00:00Z", help="début de l'historique (mode file)")
    ap.add_argument("--days", type=int, default=14, help="durée couverte par l'historique (mode file)")
    args = ap.parse_args()
    if args.n is None:
        args.n = 50000 if args.mode == "file" else 0
    restaurants = ensure_restaurants(args.restaurants, args.seed)
    (run_file if args.mode == "file" else run_kafka)(args, restaurants)


if __name__ == "__main__":
    main()
