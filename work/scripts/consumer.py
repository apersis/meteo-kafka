"""Exercice 2 - consommateur Kafka generique.

usage : python scripts/consumer.py <topic> [--duree SECONDES] [--depuis-debut]
"""
import argparse
import json
from datetime import datetime, timezone

from kafka import KafkaConsumer

parseur = argparse.ArgumentParser(description="Lit un topic Kafka et affiche les messages recus.")
parseur.add_argument("topic", help="topic a consommer")
parseur.add_argument("--serveur", default="kafka:9092", help="bootstrap servers")
parseur.add_argument("--duree", type=float, default=None,
                     help="arret apres N secondes sans nouveau message (defaut : sans fin)")
parseur.add_argument("--depuis-debut", action="store_true",
                     help="relire tout le topic au lieu des seuls nouveaux messages")
args = parseur.parse_args()


def decoder(brut):
    try:
        return json.loads(brut.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return brut.decode("utf-8", errors="replace")


consommateur = KafkaConsumer(
    args.topic,
    bootstrap_servers=args.serveur,
    auto_offset_reset="earliest" if args.depuis_debut else "latest",
    enable_auto_commit=False,
    group_id=None,
    value_deserializer=decoder,
    consumer_timeout_ms=int(args.duree * 1000) if args.duree else float("inf"),
)

print(f"lecture de '{args.topic}' sur {args.serveur} (Ctrl+C pour arreter)", flush=True)
recus = 0
try:
    for message in consommateur:
        recus += 1
        horo = datetime.fromtimestamp(message.timestamp / 1000, timezone.utc).strftime("%H:%M:%S")
        cle = message.key.decode("utf-8") if message.key else "-"
        print(f"[{horo}] p{message.partition} o{message.offset} cle={cle} | {message.value}", flush=True)
except KeyboardInterrupt:
    print("\ninterrompu", flush=True)
finally:
    consommateur.close()
    print(f"{recus} message(s) lu(s)", flush=True)
