"""Exercice 6 - producteur etendu : la ville et le pays remplacent la latitude/longitude.

Le geocodage Open-Meteo fournit les coordonnees, et chaque message porte desormais
city / country / country_code — c'est ce qui permettra le partitionnement HDFS
(/hdfs-data/{country}/{city}/) et les agregats par region.

usage : python scripts/producer_city.py --ville Paris --pays France [--repetitions N]
"""
import argparse
import json
import random
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

GEOCODAGE = "https://geocoding-api.open-meteo.com/v1/search"
API = "https://api.open-meteo.com/v1/forecast"

parseur = argparse.ArgumentParser(description="Publie la meteo d'une ville dans Kafka.")
parseur.add_argument("--ville", required=True)
parseur.add_argument("--pays", default=None, help="nom ou code ISO, pour lever une homonymie")
parseur.add_argument("--topic", default="weather_stream")
parseur.add_argument("--serveur", default="kafka:9092")
parseur.add_argument("--repetitions", type=int, default=1)
parseur.add_argument("--intervalle", type=float, default=2.0)
parseur.add_argument("--bruit", type=float, default=0.0,
                     help="demonstration : alea +/- N degres (et N m/s) autour de la mesure reelle")
args = parseur.parse_args()


def geocoder(ville, pays=None):
    reponse = requests.get(GEOCODAGE, params={"name": ville, "count": 10,
                                              "language": "en", "format": "json"}, timeout=20)
    reponse.raise_for_status()
    resultats = reponse.json().get("results") or []
    if pays:
        cherche = pays.casefold()
        resultats = [r for r in resultats
                     if cherche in (r.get("country", "").casefold(),
                                    r.get("country_code", "").casefold())] or resultats
    if not resultats:
        raise SystemExit(f"ville introuvable : {ville!r}")
    t = resultats[0]
    return {"city": t["name"], "country": t.get("country", "inconnu"),
            "country_code": t.get("country_code", "XX"),
            "latitude": t["latitude"], "longitude": t["longitude"]}


def releve(lieu):
    reponse = requests.get(API, params={"latitude": lieu["latitude"], "longitude": lieu["longitude"],
                                        "current_weather": True, "timezone": "UTC"}, timeout=20)
    reponse.raise_for_status()
    charge = reponse.json()
    courant = charge["current_weather"]
    mesure = dict(lieu)
    mesure.update({
        "elevation": charge.get("elevation"),
        "api_time": courant["time"],
        "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "temperature": courant["temperature"],
        "temperature_unit": charge["current_weather_units"]["temperature"],
        "windspeed": courant["windspeed"],
        "windspeed_unit": charge["current_weather_units"]["windspeed"],
        "winddirection": courant["winddirection"],
        "weathercode": courant["weathercode"],
        "is_day": courant["is_day"],
    })
    return mesure


lieu = geocoder(args.ville, args.pays)
base = releve(lieu)
cle = f"{base['country']}/{base['city']}"   # cle Kafka = partitionnement par region

producteur = KafkaProducer(
    bootstrap_servers=args.serveur,
    key_serializer=lambda c: c.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    acks="all", retries=3,
)

for tour in range(args.repetitions):
    mesure = dict(base)
    mesure["event_time"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    if args.bruit:
        mesure["temperature"] = round(base["temperature"] + random.uniform(-args.bruit, args.bruit), 1)
        mesure["windspeed"] = round(max(0.0, base["windspeed"]
                                        + random.uniform(-args.bruit, args.bruit) * 3.6), 1)
    producteur.send(args.topic, key=cle, value=mesure).get(timeout=15)
    if tour < args.repetitions - 1:
        time.sleep(args.intervalle)

producteur.flush()
producteur.close()
print(f"{args.repetitions} releve(s) de {cle} publie(s) dans '{args.topic}' "
      f"(base : {base['temperature']} degres, {base['windspeed']} km/h)", flush=True)
