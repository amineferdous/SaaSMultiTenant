#!/usr/bin/env python3
"""Générateur d'événements `orders` (livraison de repas).

Remplaçant compatible du producer.py fourni : si vous avez la version officielle,
utilisez-la ; celle-ci produit le même format d'événement.

Chaque commande produit une suite d'événements de changement d'état :
    CREATED -> PICKED_UP -> DELIVERED      (~88 %)
    CREATED -> CANCELLED                   (~7 %)
    CREATED -> PICKED_UP -> CANCELLED      (~5 %)
Cas réels simulés volontairement :
    ~5 % d'événements en retard (event_time décalé de 1 à 15 min dans le passé)
    ~2 % de doublons (même order_id et même status, émis deux fois)

Exemples :
    # Jalon 1 : fichier historique (déterministe grâce à --seed)
    python producer.py --mode file --n 50000 --out orders_history.jsonl
    # Jalon 2 : flux Kafka à 20 évt/s (pip install kafka-python)
    python producer.py --mode kafka --rate 20 --bootstrap kafka:9092
"""
import argparse
import heapq
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
LATE_RATE = 0.05
DUP_RATE = 0.02
PRICE = {  # (min, max) prix moyen par article en MAD
    "pizza": (45, 90), "tacos": (35, 65), "sushi": (70, 140), "marocain": (50, 110),
    "burger": (40, 80), "healthy": (45, 85), "libanais": (40, 80), "asiatique": (50, 100),
}


def load_restaurants(path):
    with open(path, encoding="utf-8") as f:
        return [json.loads(l) for l in f if l.strip()]


class OrderGenerator:
    def __init__(self, restaurants, seed):
        self.rnd = random.Random(seed)
        self.restaurants = restaurants
        # popularité non uniforme (loi de type Zipf) => un vrai "top 5" existe
        self.weights = [1.0 / (i + 1) ** 0.6 for i in range(len(restaurants))]
        self.rnd.shuffle(self.weights)
        self.seq = 0

    def order_events(self, t0):
        """Retourne la liste [(offset_secondes, event)] d'une commande."""
        r = self.rnd
        resto = r.choices(self.restaurants, self.weights)[0]
        self.seq += 1
        items = r.randint(1, 6)
        lo, hi = PRICE.get(resto["category"], (40, 90))
        base = {
            "order_id": f"ORD-{self.seq:07d}",
            "restaurant_id": resto["restaurant_id"],
            "customer_id": f"C-{r.randint(1, 20000):05d}",
            "city": resto["city"],
            "amount_mad": round(items * r.uniform(lo, hi) + r.choice([0, 0, 10, 15]), 2),
            "items_count": items,
            "distance_km": round(r.uniform(0.3, 9.0), 1),
            "courier_id": f"L-{resto['city'][:3].upper()}-{r.randint(1, 40):02d}",
        }
        u = r.random()
        if u < 0.88:
            path = [("CREATED", 0), ("PICKED_UP", r.randint(600, 1500)), ("DELIVERED", r.randint(1700, 3300))]
        elif u < 0.95:
            path = [("CREATED", 0), ("CANCELLED", r.randint(60, 600))]
        else:
            path = [("CREATED", 0), ("PICKED_UP", r.randint(600, 1500)), ("CANCELLED", r.randint(1600, 2400))]
        out = []
        for status, off in path:
            ev = dict(base, status=status)
            ts = t0 + timedelta(seconds=off)
            if r.random() < LATE_RATE:  # livreur hors réseau : l'événement est daté plus tôt
                ev["_late_s"] = r.randint(60, 900)
            ev["event_time"] = ts
            out.append((off, ev))
            if r.random() < DUP_RATE:  # doublon exact
                out.append((off, dict(ev)))
        return out


def fmt(ev, emit_time):
    ev = dict(ev)
    late = ev.pop("_late_s", 0)
    ev["event_time"] = (emit_time - timedelta(seconds=late)).strftime("%Y-%m-%dT%H:%M:%SZ")
    return ev


def run_file(gen, n, out_path, start):
    """Génère n événements datés sur ~15 jours à partir de `start`, triés par heure d'émission."""
    pending, t, step = [], start, timedelta(seconds=26)
    while len(pending) < n:
        for off, ev in gen.order_events(t):
            pending.append((ev["event_time"], len(pending), ev))
        t += step
    pending.sort(key=lambda x: (x[0], x[1]))
    with open(out_path, "w", encoding="utf-8") as f:
        for emit_time, _, ev in pending[:n]:
            f.write(json.dumps(fmt(ev, emit_time), ensure_ascii=False) + "\n")
    print(f"{n} événements écrits dans {out_path}")


def run_kafka(gen, rate, bootstrap, topic, max_events):
    try:
        from kafka import KafkaProducer
    except ImportError:
        sys.exit("kafka-python manquant : pip install kafka-python")
    prod = KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k.encode(),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode(),
        acks="all",
    )
    # Une commande produit en moyenne ~2,9 événements, étalés sur sa durée de vie
    # (cycle accéléré x60 : PICKED_UP après 10-25 s, DELIVERED après 28-55 s).
    # On démarre donc une nouvelle commande toutes les EVENTS_PER_ORDER / rate secondes,
    # et on émet chaque événement à son heure prévue : débit moyen ≈ rate.
    EVENTS_PER_ORDER = 2.9
    scheduled, seq, sent = [], 0, 0
    t_start = next_order = time.time()
    while max_events is None or sent < max_events:
        now_s = time.time()
        while next_order <= now_s:
            for off, ev in gen.order_events(datetime.now(timezone.utc)):
                seq += 1
                heapq.heappush(scheduled, (next_order + off / 60.0, seq, ev))
            next_order += EVENTS_PER_ORDER / rate
        while scheduled and scheduled[0][0] <= now_s and (max_events is None or sent < max_events):
            _, _, ev = heapq.heappop(scheduled)
            msg = fmt(ev, datetime.now(timezone.utc))
            prod.send(topic, key=msg["order_id"], value=msg)
            sent += 1
            if sent % 200 == 0:
                print(f"{sent} événements envoyés ({sent / (time.time() - t_start):.1f} evt/s)", flush=True)
        wake = min(next_order, scheduled[0][0] if scheduled else next_order)
        time.sleep(max(0.0, min(0.05, wake - time.time())))
    prod.flush()


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=["file", "kafka"], required=True)
    p.add_argument("--n", type=int, default=50000, help="nombre d'événements (mode file)")
    p.add_argument("--max-events", type=int, default=None, help="arrêt après N événements (mode kafka, défaut : infini)")
    p.add_argument("--out", default=os.path.join(HERE, "orders_history.jsonl"))
    p.add_argument("--rate", type=float, default=20, help="événements/seconde (mode kafka)")
    p.add_argument("--bootstrap", default="localhost:9094")
    p.add_argument("--topic", default="orders")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--restaurants", default=os.path.join(HERE, "restaurants.json"))
    p.add_argument("--start", default="2026-11-01T00:00:00Z", help="début de l'historique (mode file)")
    a = p.parse_args()

    gen = OrderGenerator(load_restaurants(a.restaurants), a.seed)
    if a.mode == "file":
        start = datetime.strptime(a.start, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        run_file(gen, a.n, a.out, start)
    else:
        run_kafka(gen, a.rate, a.bootstrap, a.topic, a.max_events)


if __name__ == "__main__":
    main()
