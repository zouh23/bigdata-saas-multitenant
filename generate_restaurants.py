#!/usr/bin/env python3
"""
Générateur du référentiel restaurants.json (200 lignes).
Champs : identifiant (restaurant_id), nom, ville, catégorie (pizza, tacos, sushi, marocain, burger, etc.),
latitude, longitude.
"""
import json
import random

CITIES = {
    "Casablanca": {"lat": 33.5731, "lon": -7.5898},
    "Rabat": {"lat": 34.0209, "lon": -6.8416},
    "Marrakech": {"lat": 31.6295, "lon": -7.9811},
    "Tanger": {"lat": 35.7595, "lon": -5.8340},
    "Fes": {"lat": 34.0181, "lon": -5.0078},
    "Agadir": {"lat": 30.4278, "lon": -9.5981}
}

CATEGORIES = ["marocain", "pizza", "tacos", "sushi", "burger", "chawarma", "italien", "patisserie"]

NAMES_PREFIX = [
    "Dar", "Riad", "Le Gourmet", "Snack", "Pizza", "Palais du", "Chez", "Saveurs de",
    "Atlas", "Medina", "Oasis", "Mama", "Master", "Golden", "Royal", "Bistrot"
]

NAMES_SUFFIX = [
    "Zaki", "Maroc", "Delice", "Express", "Gusto", "Tagine", "Wok", "Burger",
    "Fassi", "Casa", "Bahia", "Corniche", "Etoile", "Tradition", "Fusion", "Prestige"
]

def generate_restaurants(count=200, output_path="restaurants.json"):
    random.seed(42)  # Reproductibilité
    restaurants = []
    used_names = set()

    for i in range(1, count + 1):
        r_id = f"R-{i:03d}"
        city = random.choice(list(CITIES.keys()))
        category = random.choice(CATEGORIES)
        
        while True:
            name = f"{random.choice(NAMES_PREFIX)} {random.choice(NAMES_SUFFIX)}"
            if name not in used_names:
                used_names.add(name)
                break
        
        # Ajout d'une petite variation géographique réaliste autour du centre-ville (+- ~5km)
        lat = round(CITIES[city]["lat"] + random.uniform(-0.05, 0.05), 6)
        lon = round(CITIES[city]["lon"] + random.uniform(-0.05, 0.05), 6)
        
        doc = {
            "restaurant_id": r_id,
            "name": name,
            "city": city,
            "category": category,
            "latitude": lat,
            "longitude": lon
        }
        restaurants.append(doc)

    with open(output_path, "w", encoding="utf-8") as f:
        for r in restaurants:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")

    print(f"[OK] {count} restaurants générés dans {output_path}")

if __name__ == "__main__":
    generate_restaurants()
