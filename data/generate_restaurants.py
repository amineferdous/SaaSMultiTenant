#!/usr/bin/env python3
"""Génère le référentiel statique restaurants.json (200 lignes, format JSON Lines).

Usage : python generate_restaurants.py --out restaurants.json --n 200 --seed 7
"""
import argparse
import json
import random

CITIES = {
    # ville : (latitude centre, longitude centre, poids)
    "Casablanca": (33.5731, -7.5898, 0.30),
    "Rabat": (34.0209, -6.8416, 0.18),
    "Marrakech": (31.6295, -7.9811, 0.17),
    "Tanger": (35.7595, -5.8340, 0.13),
    "Fes": (34.0181, -5.0078, 0.12),
    "Agadir": (30.4278, -9.5981, 0.10),
}
CATEGORIES = ["pizza", "tacos", "sushi", "marocain", "burger", "healthy", "libanais", "asiatique"]
PREFIXES = ["Chez", "Le", "La", "Dar", "Casa", "Street", "Mama", "Atlas", "Bab", "Riad"]
SUFFIXES = {
    "pizza": ["Pizza Napoli", "Forno", "Pizzeria Roma", "Slice"],
    "tacos": ["Tacos House", "O'Tacos", "Tacos Express", "Gringo"],
    "sushi": ["Sushi Bar", "Sakura", "Maki Time", "Tokyo Roll"],
    "marocain": ["Tajine", "Couscous Royal", "Rfissa", "Pastilla"],
    "burger": ["Burger Lab", "Smash", "Grill", "Big Bun"],
    "healthy": ["Green Bowl", "Salad Co", "Poke", "Fresh"],
    "libanais": ["Beyrouth", "Shawarma", "Cedre", "Mezze"],
    "asiatique": ["Wok", "Noodle", "Bao", "Pho"],
}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--out", default="restaurants.json")
    p.add_argument("--n", type=int, default=200)
    p.add_argument("--seed", type=int, default=7)
    a = p.parse_args()
    rnd = random.Random(a.seed)
    cities = list(CITIES)
    weights = [CITIES[c][2] for c in cities]
    with open(a.out, "w", encoding="utf-8") as f:
        for i in range(1, a.n + 1):
            city = rnd.choices(cities, weights)[0]
            lat0, lon0, _ = CITIES[city]
            cat = rnd.choice(CATEGORIES)
            rec = {
                "restaurant_id": f"R-{i:03d}",
                "name": f"{rnd.choice(PREFIXES)} {rnd.choice(SUFFIXES[cat])}",
                "city": city,
                "category": cat,
                "latitude": round(lat0 + rnd.uniform(-0.05, 0.05), 6),
                "longitude": round(lon0 + rnd.uniform(-0.05, 0.05), 6),
            }
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    print(f"{a.n} restaurants écrits dans {a.out}")


if __name__ == "__main__":
    main()
