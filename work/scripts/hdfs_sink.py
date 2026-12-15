"""Exercice 7 - consommateur Kafka qui deverse weather_transformed dans HDFS.

Arborescence imposee par le sujet : /hdfs-data/{country}/{city}/alerts.json

Le fichier contient le journal complet des releves transformes (une ligne JSON par releve,
format JSON Lines), chacun portant ses deux niveaux d'alerte. On ne garde pas que les
level_1/level_2 : l'exercice 8 a besoin des releves normaux pour tracer les courbes de
temperature et de vent. L'option --alertes-seulement applique la lecture stricte du sujet.

Relire depuis le debut et reecrire les fichiers rend le script idempotent : on peut le
rejouer autant de fois qu'on veut sans dupliquer de lignes.

usage : python scripts/hdfs_sink.py [--topic weather_transformed] [--alertes-seulement]
"""
import argparse
import json
from collections import defaultdict

from hdfs import InsecureClient
from kafka import KafkaConsumer

parseur = argparse.ArgumentParser(description="Deverse un topic Kafka dans HDFS.")
parseur.add_argument("--topic", default="weather_transformed")
parseur.add_argument("--serveur", default="kafka:9092")
parseur.add_argument("--hdfs", default="http://namenode:9870")
parseur.add_argument("--utilisateur", default="root")
parseur.add_argument("--racine", default="/hdfs-data")
parseur.add_argument("--fichier", default="alerts.json")
parseur.add_argument("--duree", type=float, default=15.0, help="secondes sans message avant arret")
parseur.add_argument("--alertes-seulement", action="store_true",
                     help="ne garder que les releves en level_1 ou level_2")
args = parseur.parse_args()

client = InsecureClient(args.hdfs, user=args.utilisateur)
net = lambda s: str(s or "inconnu").strip().replace(" ", "_").replace("/", "_")

consommateur = KafkaConsumer(
    args.topic, bootstrap_servers=args.serveur,
    auto_offset_reset="earliest", enable_auto_commit=False, group_id=None,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    consumer_timeout_ms=int(args.duree * 1000),
)

paquets = defaultdict(list)
lus = 0
for message in consommateur:
    releve = message.value
    lus += 1
    if args.alertes_seulement and releve.get("wind_alert_level") == "level_0" \
            and releve.get("heat_alert_level") == "level_0":
        continue
    paquets[(net(releve.get("country")), net(releve.get("city")))].append(releve)
consommateur.close()

ecrits = 0
for (pays, ville), releves in sorted(paquets.items()):
    chemin = f"{args.racine}/{pays}/{ville}/{args.fichier}"
    contenu = "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in releves)
    client.write(chemin, data=contenu.encode("utf-8"), overwrite=True)
    ecrits += len(releves)
    print(f"{chemin:<60} {len(releves):>5} ligne(s)", flush=True)

print(f"\n{lus} message(s) lu(s) sur '{args.topic}', {ecrits} ligne(s) ecrite(s) dans HDFS", flush=True)
