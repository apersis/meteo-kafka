# === CELL config ===
"""Configuration commune aux exercices 2 a 13."""
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from hdfs import InsecureClient
from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError, UnknownTopicOrPartitionError

BOOTSTRAP = "kafka:9092"              # depuis le PC : "localhost:9094"
T_STREAM = "weather_stream"           # ex. 1 et 3 : releves bruts
T_TRANSFORMED = "weather_transformed" # ex. 4 : releves + niveaux d'alerte
T_HISTORY = "weather_history_raw"     # ex. 9 : series historiques
T_RECORDS = "weather_records"         # ex. 10 : records climatiques
T_ANOMALIES = "weather_anomalies"     # ex. 13 : anomalies temps reel

HDFS_WEB = "http://namenode:9870"     # WebHDFS, pour le driver Python
HDFS_FS = "hdfs://namenode:9000"      # RPC, pour Spark
HDFS_USER = "root"
RACINE = "/hdfs-data"                 # racine imposee par le sujet

DOSSIER = Path("/home/jovyan/work")
SCRIPTS = DOSSIER / "scripts"
CHECKPOINTS = DOSSIER / "checkpoints"
SCRIPTS.mkdir(parents=True, exist_ok=True)
CHECKPOINTS.mkdir(parents=True, exist_ok=True)

# Le repertoire courant du noyau depend du client : JupyterLab ouvre le notebook dans son dossier,
# VS Code connecte a un serveur distant demarre a la racine du serveur. On se place explicitement
# dans work/, sinon les `%%writefile scripts/...` des cellules suivantes echouent.
os.chdir(DOSSIER)

hdfs = InsecureClient(HDFS_WEB, user=HDFS_USER)


def creer_topics(*noms, partitions=1):
    """Cree les topics manquants. Rejouable."""
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP, client_id="tp-kafka")
    for nom in noms:
        try:
            admin.create_topics([NewTopic(nom, num_partitions=partitions, replication_factor=1)])
            print(f"topic '{nom}' cree")
        except TopicAlreadyExistsError:
            print(f"topic '{nom}' deja present")
    admin.close()


def executer(commande, duree=None):
    """Lance un script et affiche sa sortie au fil de l'eau (duree : arret force, en secondes)."""
    proc = subprocess.Popen([sys.executable, *commande], cwd=str(DOSSIER),
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, bufsize=1)
    garde = threading.Timer(duree, proc.terminate) if duree else None
    if garde:
        garde.start()
    try:
        for ligne in proc.stdout:
            print(ligne.rstrip(), flush=True)
    finally:
        if garde:
            garde.cancel()
        proc.wait()
    return proc.returncode


def executer_parallele(commandes, duree=None):
    """Lance plusieurs scripts en meme temps ; affiche la sortie de chacun quand il se termine."""
    lances = [(c, subprocess.Popen([sys.executable, *c], cwd=str(DOSSIER),
                                   stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True))
              for c in commandes]
    for commande, proc in lances:
        sortie, _ = proc.communicate(timeout=duree)
        print(f"$ python {' '.join(commande)}")
        print(sortie.rstrip())
        print()


def chemin_hdfs(pays, ville, *suite):
    """/hdfs-data/{country}/{city}/... — espaces remplaces par '_' (globs Spark)."""
    net = lambda s: str(s).strip().replace(" ", "_").replace("/", "_")
    return "/".join([RACINE, net(pays), net(ville), *[net(x) for x in suite]])


def ecrire_hdfs(chemin, lignes, ajouter=False):
    """Ecrit des dicts en JSON Lines dans HDFS via WebHDFS.

    `ajouter` relit le fichier puis le reecrit en entier, au lieu d'utiliser l'append WebHDFS.
    La pile n'a qu'un seul datanode : des qu'un append rouvre un fichier existant, HDFS cherche
    un second datanode pour reconstruire le pipeline d'ecriture, n'en trouve pas, et echoue sur
    "Failed to replace a bad datanode on the existing pipeline". Relire-reecrire evite le
    probleme, et les fichiers concernes ici tiennent en quelques kilo-octets.
    """
    contenu = "".join(json.dumps(l, ensure_ascii=False) + "\n" for l in lignes)
    if ajouter and hdfs.status(chemin, strict=False):
        with hdfs.read(chemin, encoding="utf-8") as flux:
            contenu = flux.read() + contenu
    hdfs.write(chemin, data=contenu.encode("utf-8"), overwrite=True)
    return len(lignes)


TOUS_LES_TOPICS = [T_STREAM, T_TRANSFORMED, T_HISTORY, T_RECORDS, T_ANOMALIES]


def remise_a_zero():
    """Efface topics, checkpoints et donnees HDFS : un parcours du TP reparti de zero."""
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP, client_id="tp-kafka")
    try:
        admin.delete_topics(TOUS_LES_TOPICS)
        print("topics supprimes :", ", ".join(TOUS_LES_TOPICS))
        time.sleep(5)   # la suppression est asynchrone cote broker
    except UnknownTopicOrPartitionError:
        print("aucun topic a supprimer")
    finally:
        admin.close()
    if hdfs.status(RACINE, strict=False):
        hdfs.delete(RACINE, recursive=True)
        print("HDFS", RACINE, "efface")
    for marque in CHECKPOINTS.glob("*"):
        shutil.rmtree(marque, ignore_errors=True)
    print("checkpoints effaces")


print("dossier courant :", Path.cwd())
print("broker          :", BOOTSTRAP)
print("HDFS (WebHDFS)  :", HDFS_WEB)
print("scripts         :", SCRIPTS)

# === CELL remise_a_zero ===
# Optionnel. Mettre a True pour repartir d'un etat vierge (topics, HDFS, checkpoints).
# Laisser a False en temps normal : les cellules sont deja rejouables telles quelles.
REMISE_A_ZERO = False

if REMISE_A_ZERO:
    remise_a_zero()
else:
    print("remise a zero ignoree (REMISE_A_ZERO = False)")

# === CELL ex1_rappel ===
# (cellule du harnais seulement : reprend l'exercice 1 deja present dans le notebook)
creer_topics(T_STREAM)
_p = KafkaProducer(bootstrap_servers=BOOTSTRAP,
                   value_serializer=lambda v: json.dumps(v).encode("utf-8"), acks="all")
_p.send(T_STREAM, {"msg": "Hello Kafka"}).get(timeout=10)
_p.close()
print("exercice 1 rejoue")

# === CELL ex2_script ===
# %%writefile scripts/consumer.py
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

# === CELL ex2_run ===
executer(["scripts/consumer.py", T_STREAM, "--depuis-debut", "--duree", "6"])

# === CELL ex3_script ===
# %%writefile scripts/producer_current.py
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

# === CELL ex3_run ===
creer_topics(T_STREAM)
executer(["scripts/producer_current.py", "48.8534", "2.3488",
          "--repetitions", "6", "--intervalle", "10"])

# === CELL ex3_verif ===
executer(["scripts/consumer.py", T_STREAM, "--depuis-debut", "--duree", "6"])

# === CELL spark_session ===
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField, StructType)

spark = (SparkSession.builder
         .appName("TP Kafka meteo")
         .master("spark://spark-master:7077")   # le cluster de la pile, pas local[*]
         .config("spark.cores.max", "2")
         .config("spark.executor.memory", "2g")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

FMT_ISO = "yyyy-MM-dd'T'HH:mm:ss'Z'"   # format des horodatages echanges en JSON

print("Spark", spark.version, "| master", spark.sparkContext.master)
print("Spark UI : http://localhost:4040")

# === CELL ex4_schema ===
SCHEMA_STREAM = StructType([
    StructField("city", StringType()),
    StructField("country", StringType()),
    StructField("country_code", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("elevation", DoubleType()),
    StructField("api_time", StringType()),
    StructField("event_time", StringType()),
    StructField("temperature", DoubleType()),
    StructField("temperature_unit", StringType()),
    StructField("windspeed", DoubleType()),
    StructField("windspeed_unit", StringType()),
    StructField("winddirection", DoubleType()),
    StructField("weathercode", IntegerType()),
    StructField("is_day", IntegerType()),
])

COLONNES_TRANSFORMEES = ["event_time", "city", "country", "country_code",
                         "latitude", "longitude", "temperature", "windspeed",
                         "weathercode", "wind_alert_level", "heat_alert_level"]


def transformer(brut):
    """value Kafka (JSON) -> releve typé, vent en m/s, niveaux d'alerte.

    Fonctionne a l'identique sur un DataFrame batch et sur un DataFrame streaming.
    """
    releves = (brut
               .select(F.from_json(F.col("value").cast("string"), SCHEMA_STREAM).alias("m"))
               .select("m.*")
               # le message "Hello Kafka" de l'exercice 1 ne porte aucune mesure : on l'ecarte
               .filter(F.col("temperature").isNotNull() & F.col("event_time").isNotNull()))

    return (releves
            .withColumn("event_time", F.to_timestamp("event_time", FMT_ISO))
            .withColumn("city", F.coalesce(F.col("city"), F.lit("inconnue")))
            .withColumn("country", F.coalesce(F.col("country"), F.lit("inconnu")))
            .withColumn("country_code", F.coalesce(F.col("country_code"), F.lit("XX")))
            # Open-Meteo renvoie le vent en km/h : le sujet raisonne en m/s, d'ou la conversion
            .withColumn("windspeed",
                        F.round(F.when(F.col("windspeed_unit") == "km/h", F.col("windspeed") / 3.6)
                                 .otherwise(F.col("windspeed")), 2))
            .withColumn("temperature", F.round("temperature", 1))
            .withColumn("wind_alert_level",
                        F.when(F.col("windspeed") > 20, "level_2")
                         .when(F.col("windspeed") >= 10, "level_1")
                         .otherwise("level_0"))
            .withColumn("heat_alert_level",
                        F.when(F.col("temperature") > 35, "level_2")
                         .when(F.col("temperature") >= 25, "level_1")
                         .otherwise("level_0"))
            .select(*COLONNES_TRANSFORMEES))


def lire_kafka_batch(topic, depuis="earliest"):
    return (spark.read.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", topic)
            .option("startingOffsets", depuis)
            .load())


def lire_kafka_flux(topic, depuis="earliest"):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", topic)
            .option("startingOffsets", depuis)
            .load())


transformer(lire_kafka_batch(T_STREAM)).show(5, truncate=False)

# === CELL ex4_stream ===
creer_topics(T_TRANSFORMED)

flux = transformer(lire_kafka_flux(T_STREAM))

sortie = flux.select(
    F.concat_ws("/", "country", "city").alias("key"),
    F.to_json(F.struct(
        F.date_format("event_time", FMT_ISO).alias("event_time"),
        *[c for c in COLONNES_TRANSFORMEES if c != "event_time"])).alias("value"))

requete = (sortie.writeStream
           .format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("topic", T_TRANSFORMED)
           .option("checkpointLocation", str(CHECKPOINTS / "ex4_transform"))
           # availableNow : traite tout ce qui est disponible puis s'arrete — le notebook ne bloque pas.
           # En production on mettrait .trigger(processingTime="10 seconds") et la requete tournerait sans fin.
           .trigger(availableNow=True)
           .start())
requete.awaitTermination()
print("micro-batches traites :", len(requete.recentProgress))
print("lignes ecrites        :", sum(p["numInputRows"] for p in requete.recentProgress))

# === CELL ex4_verif ===
SCHEMA_TRANSFORME = StructType([
    StructField("event_time", StringType()),
    StructField("city", StringType()),
    StructField("country", StringType()),
    StructField("country_code", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("temperature", DoubleType()),
    StructField("windspeed", DoubleType()),
    StructField("weathercode", IntegerType()),
    StructField("wind_alert_level", StringType()),
    StructField("heat_alert_level", StringType()),
])


def decoder_transforme(brut):
    return (brut
            .select(F.from_json(F.col("value").cast("string"), SCHEMA_TRANSFORME).alias("m"))
            .select("m.*")
            .withColumn("event_time", F.to_timestamp("event_time", FMT_ISO)))


decoder_transforme(lire_kafka_batch(T_TRANSFORMED)).show(10, truncate=False)

# === CELL ex5_agregats ===
flux_t = decoder_transforme(lire_kafka_flux(T_TRANSFORMED))

agregats = (flux_t
            # le watermark borne l'etat conserve : au-dela de 10 min de retard, un message est ignore
            .withWatermark("event_time", "10 minutes")
            .groupBy(F.window("event_time", "5 minutes", "1 minute").alias("fenetre"),
                     "country", "city")
            .agg(F.sum((F.col("wind_alert_level") == "level_1").cast("int")).alias("vent_l1"),
                 F.sum((F.col("wind_alert_level") == "level_2").cast("int")).alias("vent_l2"),
                 F.sum((F.col("heat_alert_level") == "level_1").cast("int")).alias("chaleur_l1"),
                 F.sum((F.col("heat_alert_level") == "level_2").cast("int")).alias("chaleur_l2"),
                 F.round(F.avg("temperature"), 2).alias("temp_moy"),
                 F.min("temperature").alias("temp_min"),
                 F.max("temperature").alias("temp_max"),
                 F.count("*").alias("nb_mesures")))

requete5 = (agregats.writeStream
            .format("memory")
            .queryName("agregats_fenetres")
            .outputMode("complete")   # chaque micro-batch republie l'etat complet des fenetres
            .trigger(availableNow=True)
            .start())
requete5.awaitTermination()
print("fenetres calculees :", spark.table("agregats_fenetres").count())

# === CELL ex5_detail ===
fenetres = (spark.table("agregats_fenetres")
            .withColumn("alertes_total", F.col("vent_l1") + F.col("vent_l2")
                        + F.col("chaleur_l1") + F.col("chaleur_l2"))
            .select(F.date_format("fenetre.start", "HH:mm").alias("debut"),
                    F.date_format("fenetre.end", "HH:mm").alias("fin"),
                    "country", "city", "nb_mesures",
                    "temp_moy", "temp_min", "temp_max",
                    "vent_l1", "vent_l2", "chaleur_l1", "chaleur_l2", "alertes_total")
            .orderBy("debut", "country", "city"))
fenetres.show(30, truncate=False)

# === CELL ex5_par_pays ===
(spark.table("agregats_fenetres")
 .groupBy(F.date_format("fenetre.start", "HH:mm").alias("debut_fenetre"), "country")
 .agg(F.countDistinct("city").alias("villes"),
      F.sum("nb_mesures").alias("mesures"),
      F.sum(F.col("vent_l1") + F.col("vent_l2")).alias("alertes_vent"),
      F.sum(F.col("chaleur_l1") + F.col("chaleur_l2")).alias("alertes_chaleur"),
      F.round(F.avg("temp_moy"), 2).alias("temp_moy"))
 .withColumn("alertes_total", F.col("alertes_vent") + F.col("alertes_chaleur"))
 .orderBy("debut_fenetre", "country")
 .show(30, truncate=False))

requete5.stop()

# === CELL ex6_geocodage ===
GEOCODAGE = "https://geocoding-api.open-meteo.com/v1/search"


def geocoder(ville, pays=None):
    """https://open-meteo.com/en/docs/geocoding-api?name=paris — ville/pays -> coordonnees."""
    # language="en" : les noms de pays renvoyes servent de dossiers HDFS, on les veut sans accents
    reponse = requests.get(GEOCODAGE, params={"name": ville, "count": 10,
                                              "language": "en", "format": "json"}, timeout=20)
    reponse.raise_for_status()
    resultats = reponse.json().get("results") or []
    if pays:
        cherche = pays.casefold()
        resultats = [r for r in resultats
                     if cherche in (r.get("country", "").casefold(), r.get("country_code", "").casefold())] or resultats
    if not resultats:
        raise LookupError(f"ville introuvable : {ville!r}")
    trouve = resultats[0]
    return {"city": trouve["name"], "country": trouve.get("country", "inconnu"),
            "country_code": trouve.get("country_code", "XX"),
            "latitude": trouve["latitude"], "longitude": trouve["longitude"]}


# Six villes reparties sur le globe : en decembre l'hemisphere sud fournit les fortes chaleurs,
# l'Atlantique nord les vents forts. De quoi faire apparaitre les trois niveaux d'alerte.
VILLES = [("Paris", "France"), ("Reykjavik", "Iceland"), ("Dubai", "United Arab Emirates"),
          ("Singapore", "Singapore"), ("Sydney", "Australia"), ("Alice Springs", "Australia")]

CATALOGUE = [geocoder(v, p) for v, p in VILLES]
for lieu in CATALOGUE:
    print(f"{lieu['city']:<15} {lieu['country']:<22} {lieu['country_code']}  "
          f"{lieu['latitude']:>8.3f} {lieu['longitude']:>9.3f}")

# === CELL ex6_script ===
# %%writefile scripts/producer_city.py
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

# === CELL ex6_run ===
# --bruit 12 : les six villes sont interrogees une fois, puis chaque releve est rejoue avec un alea.
# C'est un artifice de demonstration, assume : sans lui les niveaux level_1/level_2 n'apparaitraient
# pas forcement le jour de l'execution.
commandes = [["scripts/producer_city.py", "--ville", lieu["city"], "--pays", lieu["country"],
              "--repetitions", "10", "--intervalle", "5", "--bruit", "12"]
             for lieu in CATALOGUE]
executer_parallele(commandes, duree=180)

# === CELL ex6_relance ===
# On repasse l'exercice 4 (transformation) puis l'exercice 5 (fenetres) sur les nouveaux messages :
# cette fois ils portent une ville et un pays.
requete = (transformer(lire_kafka_flux(T_STREAM))
           .select(F.concat_ws("/", "country", "city").alias("key"),
                   F.to_json(F.struct(
                       F.date_format("event_time", FMT_ISO).alias("event_time"),
                       *[c for c in COLONNES_TRANSFORMEES if c != "event_time"])).alias("value"))
           .writeStream.format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("topic", T_TRANSFORMED)
           .option("checkpointLocation", str(CHECKPOINTS / "ex4_transform"))
           .trigger(availableNow=True).start())
requete.awaitTermination()
print("nouvelles lignes transformees :", sum(p["numInputRows"] for p in requete.recentProgress))

decoder_transforme(lire_kafka_batch(T_TRANSFORMED)).groupBy("country", "city").agg(
    F.count("*").alias("mesures"),
    F.round(F.min("temperature"), 1).alias("temp_min"),
    F.round(F.max("temperature"), 1).alias("temp_max"),
    F.round(F.max("windspeed"), 1).alias("vent_max"),
    F.sum((F.col("wind_alert_level") != "level_0").cast("int")).alias("alertes_vent"),
    F.sum((F.col("heat_alert_level") != "level_0").cast("int")).alias("alertes_chaleur"),
).orderBy("country", "city").show(truncate=False)

# === CELL ex7_script ===
# %%writefile scripts/hdfs_sink.py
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

# === CELL ex7_run ===
executer(["scripts/hdfs_sink.py", "--duree", "15"])

# === CELL ex7_verif ===
def arbre_hdfs(racine=RACINE, niveau=0):
    """Affiche recursivement le contenu d'un dossier HDFS."""
    for nom, infos in sorted(hdfs.list(racine, status=True)):
        chemin = f"{racine}/{nom}"
        if infos["type"] == "DIRECTORY":
            print("  " * niveau + nom + "/")
            arbre_hdfs(chemin, niveau + 1)
        else:
            print("  " * niveau + f"{nom}  ({infos['length']:,} octets)".replace(",", " "))


arbre_hdfs()

print("\nPremiere ligne de France/Paris/alerts.json :")
with hdfs.read(chemin_hdfs("France", "Paris", "alerts.json"), encoding="utf-8") as flux:
    print(json.dumps(json.loads(flux.readline()), ensure_ascii=False, indent=2))

# === CELL ex8_style ===
import matplotlib.pyplot as plt

# Palette categorielle : 6 teintes dans un ordre fixe (une ville = une teinte, jamais recyclee).
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17"]
# Les niveaux d'alerte sont un etat, pas une serie : palette de statut, du vert au rouge.
STATUT = {"level_0": "#0aac23", "level_1": "#fbb315", "level_2": "#dc3c3d"}
ENCRE, ENCRE_2, GRILLE, AXE = "#191919", "#666666", "#e7e7e7", "#c2c2c2"

plt.rcParams.update({
    "figure.facecolor": "#ffffff", "axes.facecolor": "#ffffff", "savefig.facecolor": "#ffffff",
    "font.size": 10, "text.color": ENCRE, "axes.labelcolor": ENCRE_2,
    "xtick.color": ENCRE_2, "ytick.color": ENCRE_2, "axes.edgecolor": AXE,
    "grid.color": GRILLE, "grid.linewidth": 0.8, "axes.axisbelow": True,
    "axes.spines.top": False, "axes.spines.right": False, "figure.dpi": 110,
})

CODES_METEO = {
    0: "ciel degage", 1: "peu nuageux", 2: "partiellement nuageux", 3: "couvert",
    45: "brouillard", 48: "brouillard givrant", 51: "bruine faible", 53: "bruine",
    55: "bruine forte", 61: "pluie faible", 63: "pluie", 65: "pluie forte",
    71: "neige faible", 73: "neige", 75: "neige forte", 80: "averses faibles",
    81: "averses", 82: "averses violentes", 95: "orage", 96: "orage et grele",
}
libelle_code = lambda c: CODES_METEO.get(int(c), f"code {int(c)}")


def habiller(ax, titre, sous_titre="", unite=""):
    """Titre a gauche, sous-titre gris, grille horizontale discrete."""
    ax.set_title(f"{titre}\n", loc="left", fontsize=13, fontweight="600", color=ENCRE)
    if sous_titre:
        ax.text(0, 1.015, sous_titre, transform=ax.transAxes,
                color=ENCRE_2, fontsize=9.5, va="bottom")
    if unite:
        ax.set_ylabel(unite, fontsize=9.5)
    ax.grid(axis="y")
    ax.tick_params(length=0)


print("style pret ;", len(SERIES), "teintes de serie disponibles")

# === CELL ex8_lecture ===
logs = (spark.read.schema(SCHEMA_TRANSFORME)
        .json(f"{HDFS_FS}{RACINE}/*/*/alerts.json")
        .filter(F.col("country") != "inconnu")      # les 3 messages sans ville de l'exercice 3
        .withColumn("horodatage", F.to_timestamp("event_time", FMT_ISO))
        .cache())

print(f"{logs.count()} releves lus depuis HDFS, "
      f"{logs.select('city').distinct().count()} villes, "
      f"{logs.select('country').distinct().count()} pays")

# toPandas() sur des colonnes deja agregees ou formatees : on ne transporte pas d'horodatage brut
courbes = (logs.select(F.date_format("horodatage", "HH:mm:ss").alias("heure"),
                       "country", "city", "temperature", "windspeed")
           .orderBy("heure").toPandas())
courbes.head()

# === CELL ex8_fig1 ===
villes = sorted(courbes["city"].unique())
couleur_ville = dict(zip(villes, SERIES))     # affectation fixe : une ville garde sa teinte partout

fig, ax = plt.subplots(figsize=(10, 4.6))
for ville in villes:
    bloc = courbes[courbes["city"] == ville]
    ax.plot(bloc["heure"], bloc["temperature"], label=ville,
            color=couleur_ville[ville], linewidth=2, marker="o", markersize=5,
            markeredgecolor="#ffffff", markeredgewidth=1.5)

habiller(ax, "Evolution de la temperature",
         "bandes de fond : alerte chaleur level_1 (25-35 degres) et level_2 (au-dela de 35)",
         "degres Celsius")
# bandes plutot que lignes annotees : aucune etiquette ne vient se poser sur les courbes
ax.axhspan(25, 35, color=STATUT["level_1"], alpha=0.08, zorder=0)
ax.axhspan(35, max(40, courbes["temperature"].max() + 2),
           color=STATUT["level_2"], alpha=0.08, zorder=0)
ax.legend(frameon=False, ncol=3, fontsize=9, labelcolor=ENCRE_2, loc="lower left",
          bbox_to_anchor=(0, -0.42))
ax.tick_params(axis="x", rotation=45, labelsize=8)
plt.tight_layout()
plt.show()

# contraste faible pour certaines teintes sur fond blanc : la table de releve accompagne la figure
logs.groupBy("city").agg(F.round(F.min("temperature"), 1).alias("min"),
                         F.round(F.avg("temperature"), 1).alias("moyenne"),
                         F.round(F.max("temperature"), 1).alias("max")).orderBy("city").show()

# === CELL ex8_fig2 ===
fig, ax = plt.subplots(figsize=(10, 4.6))
for ville in villes:
    bloc = courbes[courbes["city"] == ville]
    ax.plot(bloc["heure"], bloc["windspeed"], label=ville,
            color=couleur_ville[ville], linewidth=2, marker="o", markersize=5,
            markeredgecolor="#ffffff", markeredgewidth=1.5)

habiller(ax, "Evolution de la vitesse du vent",
         "bandes de fond : alerte vent level_1 (10-20 m/s) et level_2 (au-dela de 20)",
         "metres par seconde")
ax.axhspan(10, 20, color=STATUT["level_1"], alpha=0.08, zorder=0)
ax.axhspan(20, max(25, courbes["windspeed"].max() + 2),
           color=STATUT["level_2"], alpha=0.08, zorder=0)
ax.legend(frameon=False, ncol=3, fontsize=9, labelcolor=ENCRE_2, loc="lower left",
          bbox_to_anchor=(0, -0.42))
ax.tick_params(axis="x", rotation=45, labelsize=8)
plt.tight_layout()
plt.show()

logs.groupBy("city").agg(F.round(F.min("windspeed"), 1).alias("min"),
                         F.round(F.avg("windspeed"), 1).alias("moyenne"),
                         F.round(F.max("windspeed"), 1).alias("max")).orderBy("city").show()

# === CELL ex8_fig3 ===
niveaux = ["level_0", "level_1", "level_2"]
compte = {
    "vent": logs.groupBy("wind_alert_level").count().toPandas()
                .set_index("wind_alert_level")["count"].to_dict(),
    "chaleur": logs.groupBy("heat_alert_level").count().toPandas()
                   .set_index("heat_alert_level")["count"].to_dict(),
}

fig, ax = plt.subplots(figsize=(8, 4.2))
largeur = 0.38
for rang, (type_alerte, valeurs) in enumerate(compte.items()):
    hauteurs = [valeurs.get(n, 0) for n in niveaux]
    x = [i + (rang - 0.5) * (largeur + 0.02) for i in range(len(niveaux))]
    barres = ax.bar(x, hauteurs, width=largeur, label=type_alerte,
                    color=[STATUT[n] for n in niveaux],
                    edgecolor="#ffffff", linewidth=2)
    # valeur ecrite sur chaque barre : l'identite ne repose jamais sur la seule couleur
    for barre, hauteur in zip(barres, hauteurs):
        ax.text(barre.get_x() + barre.get_width() / 2, hauteur + 0.6, str(hauteur),
                ha="center", fontsize=9, color=ENCRE)
    for barre in barres:
        ax.text(barre.get_x() + barre.get_width() / 2, -1.8, type_alerte,
                ha="center", fontsize=8.5, color=ENCRE_2)

habiller(ax, "Alertes par niveau", "vent a gauche, chaleur a droite pour chaque niveau",
         "nombre de releves")
ax.set_xticks(range(len(niveaux)))
ax.set_xticklabels(niveaux, fontsize=10)
ax.tick_params(axis="x", pad=18)
plt.tight_layout()
plt.show()

# === CELL ex8_fig4 ===
frequences = (logs.groupBy("country", "weathercode").count()
              .withColumn("rang", F.row_number().over(
                  Window.partitionBy("country").orderBy(F.desc("count"), F.asc("weathercode"))))
              .filter(F.col("rang") == 1)
              .orderBy(F.desc("count"))
              .toPandas())
frequences["libelle"] = frequences["weathercode"].map(libelle_code)

fig, ax = plt.subplots(figsize=(9, 0.6 * len(frequences) + 2))
positions = range(len(frequences))
ax.barh(list(positions), frequences["count"], color=SERIES[0], height=0.62)
for y, (nombre, pays, libelle, code) in enumerate(zip(frequences["count"], frequences["country"],
                                                      frequences["libelle"], frequences["weathercode"])):
    ax.text(nombre + 0.3, y, f"{libelle} (code {code}) — {nombre} releves",
            va="center", fontsize=9, color=ENCRE)

habiller(ax, "Code meteo le plus frequent par pays",
         "code WMO majoritaire sur la periode observee")
ax.set_yticks(list(positions))
ax.set_yticklabels(frequences["country"], fontsize=10)
ax.invert_yaxis()
ax.grid(axis="y", visible=False)
ax.grid(axis="x")
ax.set_xlim(0, frequences["count"].max() * 1.9)
ax.set_xlabel("nombre de releves", fontsize=9.5)
plt.tight_layout()
plt.show()

# === CELL ex9_script ===
# %%writefile scripts/history_loader.py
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

# === CELL ex9_run ===
creer_topics(T_HISTORY, T_RECORDS, T_ANOMALIES)

# En serie, pas en parallele : six requetes simultanees sur l'API archive declenchent un 429.
for lieu in CATALOGUE:
    executer(["scripts/history_loader.py", "--ville", lieu["city"],
              "--pays", lieu["country"], "--annees", "10"], duree=300)

# === CELL ex9_verif ===
SCHEMA_HISTORIQUE = StructType([
    StructField("city", StringType()),
    StructField("country", StringType()),
    StructField("country_code", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("date", StringType()),
    StructField("temperature_2m_max", DoubleType()),
    StructField("temperature_2m_min", DoubleType()),
    StructField("temperature_2m_mean", DoubleType()),
    StructField("windspeed_10m_max", DoubleType()),
    StructField("windspeed_unit", StringType()),
    StructField("precipitation_sum", DoubleType()),
    StructField("weathercode", IntegerType()),
])

historique = (spark.read.schema(SCHEMA_HISTORIQUE)
              .json(f"{HDFS_FS}{RACINE}/*/*/weather_history_raw/*.json")
              .withColumn("jour", F.to_date("date"))
              .withColumn("annee", F.year("jour"))
              .withColumn("mois", F.month("jour"))
              # meme conversion qu'a l'exercice 4 : l'API donne des km/h, le sujet raisonne en m/s
              .withColumn("vent_max",
                          F.round(F.when(F.col("windspeed_unit") == "km/h",
                                         F.col("windspeed_10m_max") / 3.6)
                                   .otherwise(F.col("windspeed_10m_max")), 2))
              .cache())

print(f"{historique.count()} journees chargees")
(historique.groupBy("country", "city")
 .agg(F.count("*").alias("jours"),
      F.min("jour").alias("du"), F.max("jour").alias("au"),
      F.round(F.avg("temperature_2m_mean"), 1).alias("temp_moy"))
 .orderBy("country", "city").show(truncate=False))

# le meme flux est passe par Kafka : on verifie le compte dans le topic
print("messages dans", T_HISTORY, ":", lire_kafka_batch(T_HISTORY).count())

# === CELL ex10_records ===
par_ville = Window.partitionBy("country", "city")


def extremum(ordre, colonnes):
    """La ligne de tete d'une ville selon un ordre donne (row_number = 1)."""
    return (historique
            .withColumn("_rang", F.row_number().over(par_ville.orderBy(ordre)))
            .filter(F.col("_rang") == 1)
            .select("country", "city", *colonnes))


jour_chaud = extremum(F.desc("temperature_2m_max"),
                      [F.date_format("jour", "yyyy-MM-dd").alias("jour_le_plus_chaud"),
                       F.col("temperature_2m_max").alias("temp_max_decennie")])

jour_froid = extremum(F.asc("temperature_2m_min"),
                      [F.date_format("jour", "yyyy-MM-dd").alias("jour_le_plus_froid"),
                       F.col("temperature_2m_min").alias("temp_min_decennie")])

rafale = extremum(F.desc("vent_max"),
                  [F.date_format("jour", "yyyy-MM-dd").alias("jour_rafale_max"),
                   F.col("vent_max").alias("vent_max_decennie_ms")])

# periode la plus pluvieuse : cumul glissant sur 7 jours, puis le maximum par ville
glissant = Window.partitionBy("country", "city").orderBy("jour").rowsBetween(-6, 0)
pluie = (historique
         .withColumn("cumul_7j", F.round(F.sum("precipitation_sum").over(glissant), 1))
         .withColumn("_rang", F.row_number().over(par_ville.orderBy(F.desc("cumul_7j"), F.asc("jour"))))
         .filter(F.col("_rang") == 1)
         .select("country", "city",
                 F.date_format(F.date_sub("jour", 6), "yyyy-MM-dd").alias("periode_pluvieuse_debut"),
                 F.date_format("jour", "yyyy-MM-dd").alias("periode_pluvieuse_fin"),
                 F.col("cumul_7j").alias("precipitations_7j_mm")))

couverture = (historique.groupBy("country", "city")
              .agg(F.date_format(F.min("jour"), "yyyy-MM-dd").alias("decennie_debut"),
                   F.date_format(F.max("jour"), "yyyy-MM-dd").alias("decennie_fin"),
                   F.count("*").alias("jours_analyses")))

records = (couverture
           .join(jour_chaud, ["country", "city"])
           .join(jour_froid, ["country", "city"])
           .join(rafale, ["country", "city"])
           .join(pluie, ["country", "city"])
           .orderBy("country", "city"))

records.select("city", "jour_le_plus_chaud", "temp_max_decennie",
               "jour_le_plus_froid", "temp_min_decennie",
               "jour_rafale_max", "vent_max_decennie_ms").show(truncate=False)
records.select("city", "periode_pluvieuse_debut", "periode_pluvieuse_fin",
               "precipitations_7j_mm", "jours_analyses").show(truncate=False)

# === CELL ex10_publication ===
producteur_records = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    key_serializer=lambda c: c.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    acks="all", retries=3)

for ligne in records.collect():
    record = ligne.asDict()
    record["genere_le"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    cle = f"{record['country']}/{record['city']}"
    producteur_records.send(T_RECORDS, key=cle, value=record)
    chemin = chemin_hdfs(record["country"], record["city"], "weather_records", "records.json")
    ecrire_hdfs(chemin, [record])
    print(f"{cle:<35} -> topic '{T_RECORDS}' et {chemin}")

producteur_records.flush()
producteur_records.close()

# === CELL ex11_profils ===
est_alerte_vent = (F.col("vent_max") >= 10)
est_alerte_chaleur = (F.col("temperature_2m_max") >= 25)

profils = (historique.groupBy("country", "city", "mois")
           .agg(F.count("*").alias("jours"),
                F.round(F.avg("temperature_2m_mean"), 2).alias("temp_mean"),
                F.round(F.avg("vent_max"), 2).alias("wind_mean"),
                F.round(F.avg(est_alerte_vent.cast("double")), 4).alias("p_alerte_vent"),
                F.round(F.avg(est_alerte_chaleur.cast("double")), 4).alias("p_alerte_chaleur"),
                F.round(F.avg((est_alerte_vent | est_alerte_chaleur).cast("double")), 4)
                 .alias("alert_probability"))
           .orderBy("country", "city", "mois")
           .cache())

MOIS = ["janvier", "fevrier", "mars", "avril", "mai", "juin",
        "juillet", "aout", "septembre", "octobre", "novembre", "decembre"]

(profils.filter(F.col("city") == "Paris")
 .select("mois", "jours", "temp_mean", "wind_mean", "alert_probability")
 .show(12, truncate=False))

for lieu in CATALOGUE:
    chemin = chemin_hdfs(lieu["country"], lieu["city"], "seasonal_profile")
    (profils.filter((F.col("country") == lieu["country"]) & (F.col("city") == lieu["city"]))
     .coalesce(1).write.mode("overwrite").json(f"{HDFS_FS}{chemin}"))
    print(f"{lieu['country']}/{lieu['city']:<15} -> {chemin}/")

# === CELL ex12_validation ===
ANNEE = datetime.now(timezone.utc).year

# 1. statistiques de dispersion et quantiles, par ville et par mois
enrichis = (historique.groupBy("country", "city", "mois")
            .agg(F.count("*").alias("jours"),
                 F.round(F.avg("temperature_2m_mean"), 2).alias("temp_mean"),
                 F.round(F.stddev("temperature_2m_mean"), 2).alias("temp_std"),
                 F.round(F.min("temperature_2m_min"), 1).alias("temp_min_observee"),
                 F.round(F.max("temperature_2m_max"), 1).alias("temp_max_observee"),
                 F.round(F.percentile_approx("temperature_2m_mean", 0.5), 2).alias("temp_mediane"),
                 F.round(F.percentile_approx("temperature_2m_mean", 0.25), 2).alias("temp_q25"),
                 F.round(F.percentile_approx("temperature_2m_mean", 0.75), 2).alias("temp_q75"),
                 F.round(F.avg("vent_max"), 2).alias("wind_mean"),
                 F.round(F.stddev("vent_max"), 2).alias("wind_std"),
                 F.round(F.min("vent_max"), 2).alias("wind_min_observe"),
                 F.round(F.max("vent_max"), 2).alias("wind_max_observe"),
                 F.round(F.percentile_approx("vent_max", 0.5), 2).alias("wind_mediane"),
                 F.round(F.percentile_approx("vent_max", 0.25), 2).alias("wind_q25"),
                 F.round(F.percentile_approx("vent_max", 0.75), 2).alias("wind_q75"),
                 F.round(F.avg((est_alerte_vent | est_alerte_chaleur).cast("double")), 4)
                  .alias("alert_probability"))
            .cache())

# 2. controles de validite : valeurs manquantes et plages realistes
controles = (enrichis
             .withColumn("temp_realiste", F.col("temp_mean").between(-50, 60))
             .withColumn("vent_realiste", F.col("wind_mean").between(0, 60))
             .withColumn("complet", F.col("temp_mean").isNotNull() & F.col("wind_mean").isNotNull()))

bilan = (controles.groupBy("country", "city")
         .agg(F.countDistinct("mois").alias("mois_presents"),
              F.sum((~F.col("complet")).cast("int")).alias("mois_incomplets"),
              F.sum((~F.col("temp_realiste")).cast("int")).alias("temp_hors_plage"),
              F.sum((~F.col("vent_realiste")).cast("int")).alias("vent_hors_plage"))
         .withColumn("profil_valide",
                     (F.col("mois_presents") == 12) & (F.col("mois_incomplets") == 0)
                     & (F.col("temp_hors_plage") == 0) & (F.col("vent_hors_plage") == 0))
         .orderBy("country", "city"))
bilan.show(truncate=False)

(enrichis.filter(F.col("city") == "Paris").orderBy("mois")
 .select("mois", "temp_mean", "temp_std", "temp_mediane", "temp_q25", "temp_q75",
         "temp_min_observee", "temp_max_observee")
 .show(12, truncate=False))

# === CELL ex12_sauvegarde ===
valide = {(l["country"], l["city"]): l["profil_valide"] for l in bilan.collect()}
lignes = [l.asDict() for l in enrichis.orderBy("country", "city", "mois").collect()]

for lieu in CATALOGUE:
    mois_ville = [{k: v for k, v in l.items() if k not in ("country", "city")}
                  for l in lignes if l["country"] == lieu["country"] and l["city"] == lieu["city"]]
    for mois in mois_ville:
        mois["mois_libelle"] = MOIS[mois["mois"] - 1]
    profil = {
        "city": lieu["city"], "country": lieu["country"], "country_code": lieu["country_code"],
        "latitude": lieu["latitude"], "longitude": lieu["longitude"],
        "year": ANNEE,
        "genere_le": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": "archive-api.open-meteo.com, 10 ans de donnees quotidiennes",
        "profil_valide": bool(valide[(lieu["country"], lieu["city"])]),
        "mois_attendus": 12, "mois_presents": len(mois_ville),
        "controles": {"temperature_min_admise": -50, "temperature_max_admise": 60,
                      "vent_min_admis": 0, "vent_max_admis": 60},
        "months": mois_ville,
    }
    chemin = chemin_hdfs(lieu["country"], lieu["city"], "seasonal_profile_enriched", ANNEE, "profile.json")
    hdfs.write(chemin, data=json.dumps(profil, ensure_ascii=False, indent=1).encode("utf-8"),
               overwrite=True)
    print(f"{chemin:<75} {len(mois_ville)} mois, valide={profil['profil_valide']}")

# === CELL ex13_reference ===
# Cote batch : les profils saisonniers enrichis de l'exercice 12, relus depuis HDFS.
profils_bruts = (spark.read.option("multiLine", True)
                 .json(f"{HDFS_FS}{RACINE}/*/*/seasonal_profile_enriched/*/profile.json"))

reference = (profils_bruts
             .select("country", "city", "year", F.explode("months").alias("m"))
             # country_code n'est pas repris : il arrive deja par le flux temps reel,
             # et le garder des deux cotes rendrait la jointure ambigue
             .select("country", "city",
                     F.col("m.mois").alias("mois"),
                     F.col("m.temp_mean").alias("temp_mean"),
                     F.col("m.temp_std").alias("temp_std"),
                     F.col("m.wind_mean").alias("wind_mean"),
                     F.col("m.wind_std").alias("wind_std"),
                     F.col("m.alert_probability").alias("alert_probability"))
             .cache())

print(f"{reference.count()} lignes de reference ({reference.select('city').distinct().count()} villes x 12 mois)")
reference.filter(F.col("city") == "Dubai").orderBy("mois").show(12, truncate=False)

# === CELL ex13_detection ===
SEUIL_TEMP = 5.0          # ecart absolu en degres au-dela duquel on parle d'anomalie
SEUIL_VENT_SIGMA = 2.0    # nombre d'ecarts-types au-dela de la moyenne historique
SEUIL_RARETE = 0.10       # une alerte est "inattendue" si l'histoire la donne a moins de 10 %

flux_anomalies = (decoder_transforme(lire_kafka_flux(T_TRANSFORMED))
                  .filter(F.col("country") != "inconnu")
                  .withColumn("mois", F.month("event_time")))

# Jointure Batch vs Speed : cle = (country, city, mois). Le cote batch tient en memoire -> broadcast.
joint = flux_anomalies.join(F.broadcast(reference), ["country", "city", "mois"], "inner")

ecart_temp = F.col("temperature") - F.col("temp_mean")
alerte_reelle = (F.col("wind_alert_level") != "level_0") | (F.col("heat_alert_level") != "level_0")

candidats = joint.withColumn("candidats", F.array(
    F.struct(F.lit("temperature").alias("variable"),
             F.col("temperature").cast("double").alias("observed_value"),
             F.col("temp_mean").cast("double").alias("expected_value"),
             (F.abs(ecart_temp) > SEUIL_TEMP).alias("is_anomaly"),
             F.when(ecart_temp > 0, "heat_wave").otherwise("cold_spell").alias("anomaly_type")),
    F.struct(F.lit("windspeed").alias("variable"),
             F.col("windspeed").cast("double").alias("observed_value"),
             F.round(F.col("wind_mean") + SEUIL_VENT_SIGMA * F.col("wind_std"), 2)
              .cast("double").alias("expected_value"),
             (F.col("windspeed") > F.col("wind_mean") + SEUIL_VENT_SIGMA * F.col("wind_std"))
              .alias("is_anomaly"),
             F.lit("wind_burst").alias("anomaly_type")),
    F.struct(F.lit("alert_frequency").alias("variable"),
             F.lit(1.0).alias("observed_value"),
             F.col("alert_probability").cast("double").alias("expected_value"),
             (alerte_reelle & (F.col("alert_probability") < SEUIL_RARETE)).alias("is_anomaly"),
             F.lit("unexpected_alert").alias("anomaly_type"))))

anomalies = (candidats
             .select("event_time", "city", "country", "country_code",
                     "wind_alert_level", "heat_alert_level",
                     F.explode("candidats").alias("c"))
             .select(F.date_format("event_time", FMT_ISO).alias("event_time"),
                     F.year("event_time").alias("annee"), F.month("event_time").alias("mois"),
                     "city", "country", "country_code",
                     "c.variable", "c.observed_value", "c.expected_value",
                     "c.is_anomaly", "c.anomaly_type",
                     "wind_alert_level", "heat_alert_level")
             .filter(F.col("is_anomaly")))

CHAMPS_ANOMALIE = ["city", "country", "event_time", "variable",
                   "observed_value", "expected_value", "is_anomaly", "anomaly_type"]


def deverser_anomalies(lot, numero_lot):
    """Un seul parcours du micro-batch, deux destinations : Kafka et HDFS."""
    lot.persist()
    try:
        (lot.select(F.concat_ws("/", "country", "city").alias("key"),
                    F.to_json(F.struct(*CHAMPS_ANOMALIE)).alias("value"))
            .write.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("topic", T_ANOMALIES)
            .save())

        paquets = {}
        for ligne in lot.collect():
            enregistrement = ligne.asDict()
            cle = (enregistrement["country"], enregistrement["city"],
                   enregistrement["annee"], f"{enregistrement['mois']:02d}")
            paquets.setdefault(cle, []).append(enregistrement)

        for (pays, ville, annee, mois), enregistrements in sorted(paquets.items()):
            chemin = chemin_hdfs(pays, ville, "anomalies", annee, mois, "anomalies.json")
            ecrire_hdfs(chemin, enregistrements, ajouter=True)
        print(f"lot {numero_lot} : {lot.count()} anomalie(s), {len(paquets)} fichier(s) HDFS")
    finally:
        lot.unpersist()


requete13 = (anomalies.writeStream
             .foreachBatch(deverser_anomalies)
             .option("checkpointLocation", str(CHECKPOINTS / "ex13_anomalies"))
             .trigger(availableNow=True)
             .start())
requete13.awaitTermination()
print("anomalies traitees :", sum(p["numInputRows"] for p in requete13.recentProgress))

# === CELL ex13_verif ===
publiees = (lire_kafka_batch(T_ANOMALIES)
            .select(F.from_json(F.col("value").cast("string"), StructType([
                StructField("city", StringType()), StructField("country", StringType()),
                StructField("event_time", StringType()), StructField("variable", StringType()),
                StructField("observed_value", DoubleType()), StructField("expected_value", DoubleType()),
                StructField("is_anomaly", StringType()), StructField("anomaly_type", StringType()),
            ])).alias("a")).select("a.*"))

print(f"{publiees.count()} anomalies dans le topic '{T_ANOMALIES}'")
publiees.groupBy("country", "city", "anomaly_type").count().orderBy(F.desc("count")).show(20, truncate=False)
publiees.orderBy("event_time").show(5, truncate=False)

print("\nArborescence des anomalies dans HDFS :")
for lieu in CATALOGUE:
    base = chemin_hdfs(lieu["country"], lieu["city"], "anomalies")
    if not hdfs.status(base, strict=False):
        continue
    for annee in hdfs.list(base):
        for mois in hdfs.list(f"{base}/{annee}"):
            chemin = f"{base}/{annee}/{mois}/anomalies.json"
            with hdfs.read(chemin, encoding="utf-8") as flux:
                nombre = sum(1 for _ in flux)
            print(f"  {chemin:<70} {nombre} ligne(s)")

# === CELL ex14_gabarit ===
# %%writefile scripts/dashboard.html.tpl
<!DOCTYPE html>
<html lang="fr">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Meteo — tableau de bord global</title>
<style>
:root{
  color-scheme: light dark;
  --plan:#f9f9f9; --surface:#ffffff; --encre:#191919; --encre-2:#666666;
  --grille:#e7e7e7; --axe:#c2c2c2; --bord:rgba(11,11,11,.10);
  --serie-1:#257de0; --serie-2:#f47230; --serie-3:#00b894;
  --serie-4:#f2a600; --serie-5:#ee7fac; --serie-6:#008a17;
  --bon:#0aac23; --attention:#fbb315; --serieux:#f18a59; --critique:#dc3c3d;
}
@media (prefers-color-scheme: dark){
  :root:not([data-theme="light"]){
    --plan:#0b0b0b; --surface:#191919; --encre:#efefef; --encre-2:#9c9c9c;
    --grille:#303030; --axe:#474747; --bord:rgba(255,255,255,.10);
    --serie-1:#338ced; --serie-2:#e76624; --serie-3:#00a888;
    --serie-4:#d28e05; --serie-5:#e24d8b; --serie-6:#0aac23;
  }
}
*{box-sizing:border-box}
body{margin:0;background:var(--plan);color:var(--encre);
     font-family:system-ui,-apple-system,"Segoe UI",sans-serif;font-size:14px;line-height:1.5}
.page{max-width:1180px;margin:0 auto;padding:28px 20px 56px}
h1{font-size:26px;margin:0 0 4px}
h2{font-size:17px;margin:0 0 2px;font-weight:600}
.sous{color:var(--encre-2);font-size:13px;margin:0}
.entete{margin-bottom:22px}
.tuiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;margin:20px 0 26px}
.tuile{background:var(--surface);border:1px solid var(--bord);border-radius:10px;padding:14px 16px}
.tuile .valeur{font-size:27px;font-weight:600;letter-spacing:-.01em}
.tuile .libelle{color:var(--encre-2);font-size:12.5px;margin-top:2px}
.carte{background:var(--surface);border:1px solid var(--bord);border-radius:10px;
       padding:18px 18px 12px;margin-bottom:20px}
.carte header{display:flex;justify-content:space-between;align-items:flex-start;gap:16px;margin-bottom:10px}
.bascule{background:none;border:1px solid var(--bord);border-radius:6px;color:var(--encre-2);
         font:inherit;font-size:12px;padding:4px 10px;cursor:pointer;white-space:nowrap}
.bascule:hover{color:var(--encre)}
.legende{display:flex;flex-wrap:wrap;gap:12px;margin-top:10px;color:var(--encre-2);font-size:12.5px}
.legende span{display:inline-flex;align-items:center;gap:6px}
.pastille{width:11px;height:11px;border-radius:3px;display:inline-block}
svg{display:block;width:100%;height:auto;overflow:visible}
.grille{stroke:var(--grille);stroke-width:1}
.axe{stroke:var(--axe);stroke-width:1}
.tick{fill:var(--encre-2);font-size:11px}
.trait{fill:none;stroke-width:2;stroke-linejoin:round;stroke-linecap:round}
.point{stroke:var(--surface);stroke-width:1.5}
.viseur{stroke:var(--axe);stroke-width:1;stroke-dasharray:3 3;visibility:hidden}
.s1{stroke:var(--serie-1)}.s2{stroke:var(--serie-2)}.s3{stroke:var(--serie-3)}
.s4{stroke:var(--serie-4)}.s5{stroke:var(--serie-5)}.s6{stroke:var(--serie-6)}
.f1{fill:var(--serie-1)}.f2{fill:var(--serie-2)}.f3{fill:var(--serie-3)}
.f4{fill:var(--serie-4)}.f5{fill:var(--serie-5)}.f6{fill:var(--serie-6)}
.bande-1{fill:var(--attention);opacity:.08}.bande-2{fill:var(--critique);opacity:.08}
table{border-collapse:collapse;width:100%;font-size:13px;font-variant-numeric:tabular-nums}
th,td{text-align:left;padding:7px 10px;border-bottom:1px solid var(--grille)}
th{color:var(--encre-2);font-weight:600;font-size:12px;text-transform:uppercase;letter-spacing:.03em}
.cache{display:none}
.infobulle{position:fixed;pointer-events:none;background:var(--surface);color:var(--encre);
           border:1px solid var(--bord);border-radius:8px;padding:8px 10px;font-size:12.5px;
           box-shadow:0 6px 20px rgba(0,0,0,.14);opacity:0;transition:opacity .08s;z-index:9}
.infobulle b{font-weight:600}
.pied{color:var(--encre-2);font-size:12px;margin-top:26px}
</style>
</head>
<body>
<div class="page">
  <div class="entete">
    <h1>Meteo — tableau de bord global</h1>
    <p class="sous">Temps reel, climatologie sur dix ans, records et anomalies.
       Toutes les donnees viennent de Kafka et de HDFS, construites par les exercices 1 a 13.</p>
  </div>
  <div class="tuiles" id="tuiles"></div>

  <section class="carte">
    <header>
      <div><h2>Temps reel — temperature</h2>
           <p class="sous">topic <code>weather_transformed</code>, archive <code>/hdfs-data/{pays}/{ville}/alerts.json</code></p></div>
      <button class="bascule" data-cible="t-reel-temp">Voir le tableau</button>
    </header>
    <div id="reel-temp"></div><div class="legende" id="leg-reel-temp"></div>
    <div class="cache" id="t-reel-temp"></div>
  </section>

  <section class="carte">
    <header>
      <div><h2>Temps reel — vitesse du vent</h2>
           <p class="sous">bandes de fond : alerte level_1 (10-20 m/s) et level_2 (au-dela de 20 m/s)</p></div>
      <button class="bascule" data-cible="t-reel-vent">Voir le tableau</button>
    </header>
    <div id="reel-vent"></div><div class="legende" id="leg-reel-vent"></div>
    <div class="cache" id="t-reel-vent"></div>
  </section>

  <section class="carte">
    <header>
      <div><h2>Climatologie — temperature moyenne par mois</h2>
           <p class="sous">profils saisonniers calcules sur dix ans d'archives (exercices 11 et 12)</p></div>
      <button class="bascule" data-cible="t-climato">Voir le tableau</button>
    </header>
    <div id="climato"></div><div class="legende" id="leg-climato"></div>
    <div class="cache" id="t-climato"></div>
  </section>

  <section class="carte">
    <header>
      <div><h2>Anomalies detectees</h2>
           <p class="sous">comparaison temps reel / profil historique, topic <code>weather_anomalies</code></p></div>
      <button class="bascule" data-cible="t-anomalies">Voir le tableau</button>
    </header>
    <div id="anomalies"></div>
    <div class="cache" id="t-anomalies"></div>
  </section>

  <section class="carte">
    <header><div><h2>Records de la decennie</h2>
      <p class="sous">topic <code>weather_records</code> — exercice 10</p></div></header>
    <div id="records"></div>
  </section>

  <p class="pied" id="pied"></p>
</div>
<div class="infobulle" id="infobulle"></div>

<script>
const D = %%DONNEES%%;
const bulle = document.getElementById("infobulle");
const nf = (v, d = 1) => (v === null || v === undefined) ? "—" : Number(v).toFixed(d);

function montrer(evt, html){
  bulle.innerHTML = html;
  bulle.style.opacity = 1;
  bulle.style.left = Math.min(evt.clientX + 14, innerWidth - bulle.offsetWidth - 10) + "px";
  bulle.style.top  = Math.min(evt.clientY + 14, innerHeight - bulle.offsetHeight - 10) + "px";
}
const cacher = () => bulle.style.opacity = 0;

/* Graphique en lignes : viseur + infobulle au survol, legende, bandes de seuil facultatives. */
function tracerLignes(cible, legende, {x, series, unite, bandes = []}){
  const L = 880, H = 320, mg = {h: 16, d: 16, b: 46, g: 52};
  const ig = L - mg.g - mg.d, ih = H - mg.h - mg.b;
  const valeurs = series.flatMap(s => s.valeurs).filter(v => v !== null);
  let bas = Math.min(...valeurs), haut = Math.max(...valeurs);
  const marge = (haut - bas || 1) * 0.12; bas -= marge; haut += marge;
  const px = i => mg.g + (x.length === 1 ? ig / 2 : i * ig / (x.length - 1));
  const py = v => mg.h + ih - (v - bas) / (haut - bas) * ih;

  const ticks = 5, pas = (haut - bas) / ticks;
  let svg = `<svg viewBox="0 0 ${L} ${H}" role="img">`;
  bandes.forEach(b => {
    const y1 = py(Math.min(b.max, haut)), y2 = py(Math.max(b.min, bas));
    if (y2 > y1) svg += `<rect class="bande-${b.niveau}" x="${mg.g}" y="${y1}" width="${ig}" height="${y2 - y1}"/>`;
  });
  for (let i = 0; i <= ticks; i++){
    const v = bas + i * pas, y = py(v);
    svg += `<line class="grille" x1="${mg.g}" y1="${y}" x2="${L - mg.d}" y2="${y}"/>`
         + `<text class="tick" x="${mg.g - 8}" y="${y + 4}" text-anchor="end">${nf(v, 0)}</text>`;
  }
  svg += `<line class="axe" x1="${mg.g}" y1="${mg.h + ih}" x2="${L - mg.d}" y2="${mg.h + ih}"/>`;
  const saut = Math.ceil(x.length / 12);
  x.forEach((etiquette, i) => { if (i % saut === 0)
    svg += `<text class="tick" x="${px(i)}" y="${H - mg.b + 20}" text-anchor="middle">${etiquette}</text>`; });
  svg += `<text class="tick" x="${mg.g - 8}" y="${mg.h - 6}" text-anchor="end">${unite}</text>`;
  svg += `<line class="viseur" id="${cible}-viseur" y1="${mg.h}" y2="${mg.h + ih}"/>`;

  series.forEach((s, rang) => {
    const n = rang % 6 + 1;
    const d = s.valeurs.map((v, i) => v === null ? null : `${px(i)},${py(v)}`)
                       .filter(Boolean).map((p, i) => (i ? "L" : "M") + p).join(" ");
    svg += `<path class="trait s${n}" d="${d}"/>`;
    s.valeurs.forEach((v, i) => { if (v !== null)
      svg += `<circle class="point f${n}" cx="${px(i)}" cy="${py(v)}" r="4"/>`; });
  });
  /* bandes de survol larges : la cible est plus grande que la marque */
  x.forEach((etiquette, i) => {
    svg += `<rect x="${px(i) - ig / (2 * Math.max(x.length - 1, 1))}" y="${mg.h}"
             width="${ig / Math.max(x.length - 1, 1)}" height="${ih}" fill="transparent"
             data-i="${i}" class="zone"/>`;
  });
  svg += `</svg>`;
  document.getElementById(cible).innerHTML = svg;

  const noeud = document.getElementById(cible);
  const viseur = document.getElementById(`${cible}-viseur`);
  noeud.querySelectorAll(".zone").forEach(zone => {
    zone.addEventListener("mousemove", evt => {
      const i = +zone.dataset.i;
      viseur.setAttribute("x1", px(i)); viseur.setAttribute("x2", px(i));
      viseur.style.visibility = "visible";
      const lignes = series.map((s, r) =>
        `<span style="color:var(--serie-${r % 6 + 1})">&#9632;</span> ${s.nom} <b>${nf(s.valeurs[i])}</b> ${unite}`)
        .join("<br>");
      montrer(evt, `<b>${x[i]}</b><br>${lignes}`);
    });
    zone.addEventListener("mouseleave", () => { viseur.style.visibility = "hidden"; cacher(); });
  });
  if (legende) document.getElementById(legende).innerHTML = series.map((s, r) =>
    `<span><i class="pastille" style="background:var(--serie-${r % 6 + 1})"></i>${s.nom}</span>`).join("");
}

/* Barres horizontales, une seule serie : pas de legende, valeur ecrite au bout. */
function tracerBarres(cible, {etiquettes, valeurs, unite, teintes}){
  const L = 880, hb = 30, H = etiquettes.length * hb + 34, mg = {g: 170, d: 150};
  const ig = L - mg.g - mg.d, maxi = Math.max(...valeurs, 1);
  let svg = `<svg viewBox="0 0 ${L} ${H}" role="img">`;
  etiquettes.forEach((e, i) => {
    const y = i * hb + 6, l = valeurs[i] / maxi * ig;
    const couleur = teintes ? teintes[i] : "var(--serie-1)";
    svg += `<text class="tick" x="${mg.g - 10}" y="${y + 14}" text-anchor="end">${e}</text>`
         + `<rect x="${mg.g}" y="${y}" width="${l}" height="19" rx="4" fill="${couleur}" data-i="${i}" class="barre"/>`
         + `<text class="tick" x="${mg.g + l + 8}" y="${y + 14}">${valeurs[i]} ${unite}</text>`;
  });
  svg += `</svg>`;
  document.getElementById(cible).innerHTML = svg;
  document.getElementById(cible).querySelectorAll(".barre").forEach(b => {
    b.addEventListener("mousemove", evt => montrer(evt,
      `<b>${etiquettes[+b.dataset.i]}</b><br>${valeurs[+b.dataset.i]} ${unite}`));
    b.addEventListener("mouseleave", cacher);
  });
}

function tracerTableau(cible, colonnes, lignes){
  document.getElementById(cible).innerHTML =
    `<table><thead><tr>${colonnes.map(c => `<th>${c.titre}</th>`).join("")}</tr></thead><tbody>` +
    lignes.map(l => `<tr>${colonnes.map(c => `<td>${l[c.cle] ?? "—"}</td>`).join("")}</tr>`).join("") +
    `</tbody></table>`;
}

/* ---- Donnees ---- */
const villes = D.villes;
const heures = [...new Set(D.temps_reel.map(r => r.heure))].sort();
const serie = (champ) => villes.map(v => ({nom: v,
  valeurs: heures.map(h => {
    const r = D.temps_reel.find(x => x.city === v && x.heure === h);
    return r ? r[champ] : null; })}));

document.getElementById("tuiles").innerHTML = [
  [D.temps_reel.length, "releves temps reel"],
  [villes.length, "villes suivies"],
  [D.journees_historiques.toLocaleString("fr-FR"), "journees d'archive"],
  [D.anomalies.length, "anomalies detectees"],
].map(([v, l]) => `<div class="tuile"><div class="valeur">${v}</div><div class="libelle">${l}</div></div>`).join("");

tracerLignes("reel-temp", "leg-reel-temp", {x: heures, series: serie("temperature"), unite: "°C",
  bandes: [{niveau: 1, min: 25, max: 35}, {niveau: 2, min: 35, max: 99}]});
tracerLignes("reel-vent", "leg-reel-vent", {x: heures, series: serie("windspeed"), unite: "m/s",
  bandes: [{niveau: 1, min: 10, max: 20}, {niveau: 2, min: 20, max: 99}]});

const MOIS = ["jan","fev","mar","avr","mai","juin","juil","aout","sep","oct","nov","dec"];
tracerLignes("climato", "leg-climato", {x: MOIS, unite: "°C",
  series: villes.map(v => ({nom: v,
    valeurs: MOIS.map((_, i) => {
      const r = D.climatologie.find(c => c.city === v && c.mois === i + 1);
      return r ? r.temp_mean : null; })}))});

const parType = {};
D.anomalies.forEach(a => parType[a.anomaly_type] = (parType[a.anomaly_type] || 0) + 1);
const typesTries = Object.keys(parType).sort((a, b) => parType[b] - parType[a]);
const TEINTE = {heat_wave: "var(--critique)", cold_spell: "var(--serie-1)",
                wind_burst: "var(--serieux)", unexpected_alert: "var(--attention)"};
tracerBarres("anomalies", {etiquettes: typesTries, valeurs: typesTries.map(t => parType[t]),
  unite: "anomalies", teintes: typesTries.map(t => TEINTE[t] || "var(--serie-1)")});

tracerTableau("records", [
  {titre: "Ville", cle: "city"}, {titre: "Pays", cle: "country"},
  {titre: "Jour le plus chaud", cle: "jour_le_plus_chaud"}, {titre: "°C", cle: "temp_max_decennie"},
  {titre: "Jour le plus froid", cle: "jour_le_plus_froid"}, {titre: "°C ", cle: "temp_min_decennie"},
  {titre: "Rafale max", cle: "jour_rafale_max"}, {titre: "m/s", cle: "vent_max_decennie_ms"},
  {titre: "7 jours les plus pluvieux", cle: "periode_pluvieuse_fin"}, {titre: "mm", cle: "precipitations_7j_mm"},
], D.records);

/* vues tableau : chaque graphique a son equivalent lisible */
tracerTableau("t-reel-temp", [{titre: "Heure", cle: "heure"}, {titre: "Ville", cle: "city"},
  {titre: "°C", cle: "temperature"}, {titre: "Alerte chaleur", cle: "heat_alert_level"}], D.temps_reel);
tracerTableau("t-reel-vent", [{titre: "Heure", cle: "heure"}, {titre: "Ville", cle: "city"},
  {titre: "m/s", cle: "windspeed"}, {titre: "Alerte vent", cle: "wind_alert_level"}], D.temps_reel);
tracerTableau("t-climato", [{titre: "Ville", cle: "city"}, {titre: "Mois", cle: "mois"},
  {titre: "Temp. moyenne", cle: "temp_mean"}, {titre: "Vent moyen", cle: "wind_mean"},
  {titre: "Proba. alerte", cle: "alert_probability"}], D.climatologie);
tracerTableau("t-anomalies", [{titre: "Ville", cle: "city"}, {titre: "Horodatage", cle: "event_time"},
  {titre: "Variable", cle: "variable"}, {titre: "Observe", cle: "observed_value"},
  {titre: "Attendu", cle: "expected_value"}, {titre: "Type", cle: "anomaly_type"}], D.anomalies);

document.querySelectorAll(".bascule").forEach(b => b.addEventListener("click", () => {
  const cible = document.getElementById(b.dataset.cible);
  const ouvert = cible.classList.toggle("cache") === false;
  b.textContent = ouvert ? "Masquer le tableau" : "Voir le tableau";
}));

document.getElementById("pied").textContent =
  `Genere le ${D.genere_le} — Kafka ${D.topics.join(", ")} · HDFS ${D.racine}`;
</script>
</body>
</html>

# === CELL ex14_donnees ===
donnees = {
    "genere_le": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
    "racine": RACINE,
    "topics": [T_STREAM, T_TRANSFORMED, T_HISTORY, T_RECORDS, T_ANOMALIES],
    "villes": sorted(l["city"] for l in CATALOGUE),
    "journees_historiques": historique.count(),
    "temps_reel": [l.asDict() for l in logs.select(
        F.date_format("horodatage", "HH:mm:ss").alias("heure"), "city", "country",
        "temperature", "windspeed", "wind_alert_level", "heat_alert_level"
    ).orderBy("heure", "city").collect()],
    "climatologie": [l.asDict() for l in profils.select(
        "city", "country", "mois", "temp_mean", "wind_mean", "alert_probability"
    ).orderBy("city", "mois").collect()],
    "records": [l.asDict() for l in records.collect()],
    "anomalies": [l.asDict() for l in publiees.orderBy("event_time", "city").collect()],
}

for nom in ("temps_reel", "climatologie", "records", "anomalies"):
    print(f"{nom:<14} {len(donnees[nom]):>5} lignes")

# === CELL ex14_page ===
gabarit = (SCRIPTS / "dashboard.html.tpl").read_text(encoding="utf-8")
page = gabarit.replace("%%DONNEES%%", json.dumps(donnees, ensure_ascii=False))
cible = DOSSIER / "dashboard.html"
cible.write_text(page, encoding="utf-8")
print(f"{cible} ecrit ({len(page):,} caracteres)".replace(",", " "))

# === CELL ex14_affichage ===
import html as _html

from IPython.display import HTML, display

# srcdoc plutot que src="dashboard.html" : la page est embarquee dans la sortie, donc elle s'affiche
# aussi bien dans JupyterLab que dans VS Code, et elle survit a un export du notebook.
display(HTML(
    f'<iframe srcdoc="{_html.escape(page, quote=True)}" '
    'style="width:100%;height:1000px;border:1px solid rgba(128,128,128,.3);border-radius:10px"></iframe>'))
