"""Exercice 9 - series historiques longues (10 ans) via l'API archive d'Open-Meteo.

Les donnees brutes partent dans le topic Kafka weather_history_raw et sont sauvegardees
dans HDFS sous /hdfs-data/{country}/{city}/weather_history_raw/daily.json.

usage : python scripts/history_loader.py --ville Paris --pays France [--annees 10]
"""
import argparse
import json
import time
from datetime import date, timedelta

import requests
from hdfs import InsecureClient
from kafka import KafkaProducer

GEOCODAGE = "https://geocoding-api.open-meteo.com/v1/search"
ARCHIVE = "https://archive-api.open-meteo.com/v1/archive"
QUOTIDIEN = ("temperature_2m_max,temperature_2m_min,temperature_2m_mean,"
             "windspeed_10m_max,precipitation_sum,weathercode")

parseur = argparse.ArgumentParser(description="Charge 10 ans de meteo quotidienne.")
parseur.add_argument("--ville", required=True)
parseur.add_argument("--pays", default=None)
parseur.add_argument("--annees", type=int, default=10)
parseur.add_argument("--topic", default="weather_history_raw")
parseur.add_argument("--serveur", default="kafka:9092")
parseur.add_argument("--hdfs", default="http://namenode:9870")
parseur.add_argument("--utilisateur", default="root")
parseur.add_argument("--racine", default="/hdfs-data")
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


lieu = geocoder(args.ville, args.pays)
# l'archive accuse quelques jours de retard : on s'arrete une semaine avant aujourd'hui
fin = date.today() - timedelta(days=7)
debut = fin.replace(year=fin.year - args.annees) + timedelta(days=1)

def telecharger(parametres, essais=5):
    """L'API archive limite le debit : on reessaie en espacant les tentatives (429)."""
    attente = 3
    for essai in range(1, essais + 1):
        reponse = requests.get(ARCHIVE, params=parametres, timeout=180)
        if reponse.status_code != 429:
            reponse.raise_for_status()
            return reponse.json()
        print(f"  429 recu, nouvelle tentative dans {attente}s ({essai}/{essais})", flush=True)
        time.sleep(attente)
        attente *= 2
    raise SystemExit("API archive saturee : reessayez dans quelques minutes")


charge = telecharger({"latitude": lieu["latitude"], "longitude": lieu["longitude"],
                      "start_date": debut.isoformat(), "end_date": fin.isoformat(),
                      "daily": QUOTIDIEN, "timezone": "UTC"})
quotidien = charge["daily"]
unites = charge["daily_units"]

journees = []
for rang, jour in enumerate(quotidien["time"]):
    journees.append({
        **lieu,
        "date": jour,
        "temperature_2m_max": quotidien["temperature_2m_max"][rang],
        "temperature_2m_min": quotidien["temperature_2m_min"][rang],
        "temperature_2m_mean": quotidien["temperature_2m_mean"][rang],
        "windspeed_10m_max": quotidien["windspeed_10m_max"][rang],
        "windspeed_unit": unites["windspeed_10m_max"],
        "precipitation_sum": quotidien["precipitation_sum"][rang],
        "weathercode": quotidien["weathercode"][rang],
    })

cle = f"{lieu['country']}/{lieu['city']}"
producteur = KafkaProducer(
    bootstrap_servers=args.serveur,
    key_serializer=lambda c: c.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    acks="all", retries=3, linger_ms=50, batch_size=131072,
)
# envoi en lot : on ne bloque pas sur chaque message, un seul flush final suffit
for journee in journees:
    producteur.send(args.topic, key=cle, value=journee)
producteur.flush()
producteur.close()

net = lambda s: str(s).strip().replace(" ", "_").replace("/", "_")
chemin = f"{args.racine}/{net(lieu['country'])}/{net(lieu['city'])}/weather_history_raw/daily.json"
client = InsecureClient(args.hdfs, user=args.utilisateur)
client.write(chemin, data="".join(json.dumps(j, ensure_ascii=False) + "\n" for j in journees).encode("utf-8"),
             overwrite=True)

print(f"{cle} : {len(journees)} journees du {debut} au {fin} -> topic '{args.topic}' et {chemin}", flush=True)
