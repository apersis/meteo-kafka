"""Exercice 3 - producteur current_weather : interroge Open-Meteo pour une latitude/longitude
et publie le releve dans le topic weather_stream.

usage : python scripts/producer_current.py <latitude> <longitude> [--repetitions N] [--intervalle S]
"""
import argparse
import json
import random
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

API = "https://api.open-meteo.com/v1/forecast"

parseur = argparse.ArgumentParser(description="Publie la meteo courante d'un point dans Kafka.")
parseur.add_argument("latitude", type=float)
parseur.add_argument("longitude", type=float)
parseur.add_argument("--topic", default="weather_stream")
parseur.add_argument("--serveur", default="kafka:9092")
parseur.add_argument("--ville", default=None, help="etiquette facultative (voir exercice 6)")
parseur.add_argument("--pays", default=None)
parseur.add_argument("--code-pays", default=None)
parseur.add_argument("--repetitions", type=int, default=1, help="nombre de releves a envoyer")
parseur.add_argument("--intervalle", type=float, default=2.0, help="secondes entre deux releves")
parseur.add_argument("--bruit", type=float, default=0.0,
                     help="demonstration : alea +/- N sur la temperature (et N km/h sur le vent), "
                          "pour faire apparaitre tous les niveaux d'alerte")
args = parseur.parse_args()


def releve(latitude, longitude):
    """Un appel a l'API. windspeed est rendu en km/h : c'est l'unite par defaut d'Open-Meteo."""
    reponse = requests.get(API, params={"latitude": latitude, "longitude": longitude,
                                        "current_weather": True, "timezone": "UTC"}, timeout=20)
    reponse.raise_for_status()
    charge = reponse.json()
    courant = charge["current_weather"]
    return {
        "city": args.ville,
        "country": args.pays,
        "country_code": args.code_pays,
        "latitude": charge["latitude"],
        "longitude": charge["longitude"],
        "elevation": charge.get("elevation"),
        # horodatage du releve renvoye par l'API : arrondi a l'heure
        "api_time": courant["time"],
        # instant d'emission : c'est lui qui sert de event_time aux fenetres Spark
        "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "temperature": courant["temperature"],
        "temperature_unit": charge["current_weather_units"]["temperature"],
        "windspeed": courant["windspeed"],
        "windspeed_unit": charge["current_weather_units"]["windspeed"],
        "winddirection": courant["winddirection"],
        "weathercode": courant["weathercode"],
        "is_day": courant["is_day"],
    }


producteur = KafkaProducer(
    bootstrap_servers=args.serveur,
    key_serializer=lambda c: c.encode("utf-8") if c else None,
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    acks="all",
    retries=3,
)

base = releve(args.latitude, args.longitude)
envoyes = 0
for tour in range(args.repetitions):
    mesure = dict(base)
    mesure["event_time"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    if args.bruit:
        mesure["temperature"] = round(base["temperature"] + random.uniform(-args.bruit, args.bruit), 1)
        mesure["windspeed"] = round(max(0.0, base["windspeed"] + random.uniform(-args.bruit, args.bruit) * 3.6), 1)
    # la cle sert au partitionnement : tous les releves d'une ville vont dans la meme partition
    cle = f"{mesure['country'] or 'inconnu'}/{mesure['city'] or 'inconnue'}"
    meta = producteur.send(args.topic, key=cle, value=mesure).get(timeout=15)
    envoyes += 1
    print(f"o{meta.offset} {cle} | {mesure['temperature']} {mesure['temperature_unit']} | "
          f"{mesure['windspeed']} {mesure['windspeed_unit']} | code {mesure['weathercode']}", flush=True)
    if tour < args.repetitions - 1:
        time.sleep(args.intervalle)

producteur.flush()
producteur.close()
print(f"{envoyes} releve(s) publie(s) dans '{args.topic}'", flush=True)
