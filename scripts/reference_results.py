#!/usr/bin/env python3
"""Calcule en Python pur (sans Spark) les résultats attendus des Parties 2 et 3,
pour vérifier les sorties Spark. Usage : python scripts/reference_results.py data/orders_history.jsonl data/restaurants.json"""
import json, sys
from collections import defaultdict, Counter
orders_path, resto_path = sys.argv[1], sys.argv[2]
rows = [json.loads(l) for l in open(orders_path, encoding="utf-8")]
seen, clean = set(), []
for o in rows:
    k = (o["order_id"], o["status"])
    if k not in seen:
        seen.add(k); clean.append(o)
print(f"événements: {len(rows)}  après dédoublonnage: {len(clean)}  doublons: {len(rows)-len(clean)}")
print("statuts:", dict(Counter(o["status"] for o in clean)))
deliv = [o for o in clean if o["status"] == "DELIVERED"]
s, c = defaultdict(float), Counter()
for o in deliv: s[o["city"]] += o["amount_mad"]; c[o["city"]] += 1
print("\nville | CA (MAD) | livraisons | panier moyen")
for city in sorted(s, key=lambda x: -s[x]):
    print(f"{city} | {s[city]:.2f} | {c[city]} | {s[city]/c[city]:.2f}")
print("\nTop 5 restaurants (livraisons):", Counter(o["restaurant_id"] for o in deliv).most_common(5))
cat = {r["restaurant_id"]: r["category"] for r in map(json.loads, open(resto_path, encoding="utf-8"))}
cc = defaultdict(float)
for o in deliv: cc[(o["city"], cat[o["restaurant_id"]])] += o["amount_mad"]
print("\nTop 5 (ville, catégorie) par CA:", [(k, round(v, 2)) for k, v in sorted(cc.items(), key=lambda x: -x[1])[:5]])
band = Counter("court" if o["distance_km"] < 2 else "moyen" if o["distance_km"] <= 5 else "long" for o in clean)
print("distance_band (toutes commandes nettoyées):", dict(band))
