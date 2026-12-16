#!/usr/bin/env python3
"""
Générateur du référentiel statique des 200 restaurants FastFood.ma.
Implémentation de remplacement conforme au cahier des charges (Projet_EcosystemeBigData2.pdf).
"""
import json
import os
import random
from pathlib import Path

CITIES = {
    "Casablanca": {"count": 70, "lat": 33.5731, "lon": -7.5898, "prefix": "CAS"},
    "Rabat": {"count": 50, "lat": 34.0209, "lon": -6.8416, "prefix": "RAB"},
    "Marrakech": {"count": 45, "lat": 31.6295, "lon": -7.9811, "prefix": "MAR"},
    "Tanger": {"count": 35, "lat": 35.7595, "lon": -5.8340, "prefix": "TAN"},
}

CATEGORIES = ["pizza", "tacos", "sushi", "marocain", "burger", "oriental"]

NAME_PREFIXES = {
    "pizza": ["Napoli", "Roma", "Bella", "Vesuvio", "Mama", "Milano", "WoodFire", "CasaPizza"],
    "tacos": ["O'Tacos", "King Tacos", "Tacos Lyon", "Street Tacos", "Chili", "TacoBox", "MexiFast", "TacosPlus"],
    "sushi": ["Sakura", "Tokyo", "SushiBar", "Kyoto", "Zen", "Umami", "Nori", "Osaka"],
    "marocain": ["Dar Tajine", "Riad", "Atlas", "Marrakech Express", "Fes Kitchen", "Zellige", "Medina", "Couscous House"],
    "burger": ["Smash", "BurgerLab", "Grill House", "Texas", "Urban Burger", "Beefy", "Prime", "Chef Burger"],
    "oriental": ["Levant", "Sham", "Beyrouth", "Istanbul", "Aladdin", "Falafel King", "Orient Express", "Cedre"],
}

NEIGHBORHOODS = {
    "Casablanca": ["Maarif", "Anfa", "Ain Diab", "Gauthier", "Bourgogne", "Sidi Maarouf", "Oasis", "Racine"],
    "Rabat": ["Agdal", "Hassan", "Hay Riad", "Souissi", "Ocean", "Akkari", "Yacoub El Mansour"],
    "Marrakech": ["Gueliz", "Hivernage", "Medina", "Palmeraie", "Semlalia", "Targa", "Sidi Ghanem"],
    "Tanger": ["Malabata", "Iberia", "Centre Ville", "Marshan", "Boukhalef", "Bni Makada", "Cap Spartel"],
}


def generate_restaurants(output_path: str = "data/restaurants.json", seed: int = 42) -> list[dict]:
    rng = random.Random(seed)
    restaurants = []
    idx = 1

    for city, cfg in CITIES.items():
        quarters = NEIGHBORHOODS[city]
        for i in range(cfg["count"]):
            category = CATEGORIES[(idx + i) % len(CATEGORIES)]
            base_name = rng.choice(NAME_PREFIXES[category])
            quarter = rng.choice(quarters)
            rest = {
                "restaurant_id": f"R-{idx:03d}",
                "name": f"{base_name} {quarter}",
                "city": city,
                "category": category,
                "latitude": round(cfg["lat"] + rng.uniform(-0.045, 0.045), 6),
                "longitude": round(cfg["lon"] + rng.uniform(-0.045, 0.045), 6),
            }
            restaurants.append(rest)
            idx += 1

    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8", newline="\n") as f:
        for r in restaurants:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")

    return restaurants


if __name__ == "__main__":
    default_out = os.path.join(os.path.dirname(os.path.dirname(__file__)), "data", "restaurants.json")
    data = generate_restaurants(default_out)
    print(f"[generate_restaurants] {len(data)} restaurants générés dans {default_out}")
