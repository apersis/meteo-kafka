# -*- coding: utf-8 -*-
"""Exercice 14 — frontend global de visualisation meteo.

Regroupe les sorties des exercices precedents : temps reel (7), climatologie (11 et 12),
records (10) et anomalies (13). Les donnees sont relues directement dans HDFS via WebHDFS,
et le dernier onglet branche un consommateur Kafka sur les topics en direct.

    docker compose up -d streamlit   ->   http://localhost:8501
"""
import json
import os
from datetime import datetime, timezone

import altair as alt
import pandas as pd
import streamlit as st
from hdfs import InsecureClient
from kafka import KafkaConsumer

HDFS_WEB = os.environ.get("HDFS_WEB", "http://namenode:9870")
HDFS_USER = os.environ.get("HDFS_USER", "root")
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
RACINE = "/hdfs-data"

# Palette categorielle : une ville garde sa teinte dans tous les graphiques, jamais recyclee.
# Deux jeux : les memes six teintes, calees sur un fond clair ou sur un fond sombre. Ce n'est pas
# une inversion automatique, chaque pas a ete choisi pour son fond.
SERIES_CLAIR = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17"]
SERIES_SOMBRE = ["#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b", "#0aac23"]
# Les niveaux d'alerte sont un etat ordonne, pas une serie : palette de statut.
STATUT = {"level_0": "#0aac23", "level_1": "#fbb315", "level_2": "#dc3c3d"}
TEINTE_ANOMALIE = {"heat_wave": "#dc3c3d", "cold_spell": "#257de0",
                   "wind_burst": "#f18a59", "unexpected_alert": "#fbb315"}
ENCRE_2 = "#666666"
MOIS = ["jan", "fev", "mar", "avr", "mai", "juin", "juil", "aout", "sep", "oct", "nov", "dec"]

st.set_page_config(page_title="Meteo — tableau de bord global", page_icon="meteo",
                   layout="wide", initial_sidebar_state="expanded")

try:
    SOMBRE = st.context.theme.type == "dark"
except Exception:          # versions de Streamlit qui n'exposent pas le theme
    SOMBRE = False
SERIES = SERIES_SOMBRE if SOMBRE else SERIES_CLAIR


# --------------------------------------------------------------------------- lecture HDFS

def _lire_jsonl(client, chemin):
    with client.read(chemin, encoding="utf-8") as flux:
        return [json.loads(ligne) for ligne in flux if ligne.strip()]


@st.cache_data(ttl=60, show_spinner="Lecture de HDFS…")
def charger():
    """Parcourt /hdfs-data/{pays}/{ville}/ et rend quatre tables."""
    client = InsecureClient(HDFS_WEB, user=HDFS_USER)
    if not client.status(RACINE, strict=False):
        return (pd.DataFrame(),) * 4

    releves, profils, records, anomalies = [], [], [], []
    for pays in client.list(RACINE):
        if pays == "inconnu":            # les releves sans ville de l'exercice 3
            continue
        for ville in client.list(f"{RACINE}/{pays}"):
            base = f"{RACINE}/{pays}/{ville}"
            contenu = client.list(base)

            if "alerts.json" in contenu:
                releves += _lire_jsonl(client, f"{base}/alerts.json")

            if "weather_records" in contenu:
                records += _lire_jsonl(client, f"{base}/weather_records/records.json")

            if "seasonal_profile_enriched" in contenu:
                for annee in client.list(f"{base}/seasonal_profile_enriched"):
                    with client.read(f"{base}/seasonal_profile_enriched/{annee}/profile.json",
                                     encoding="utf-8") as flux:
                        profil = json.load(flux)
                    for mois in profil["months"]:
                        profils.append({"city": profil["city"], "country": profil["country"],
                                        "year": profil["year"], **mois})

            if "anomalies" in contenu:
                for annee in client.list(f"{base}/anomalies"):
                    for mois in client.list(f"{base}/anomalies/{annee}/"):
                        anomalies += _lire_jsonl(
                            client, f"{base}/anomalies/{annee}/{mois}/anomalies.json")

    df_releves = pd.DataFrame(releves)
    if not df_releves.empty:
        df_releves["horodatage"] = pd.to_datetime(df_releves["event_time"], utc=True)
        df_releves = decouper_sessions(df_releves)

    df_anomalies = pd.DataFrame(anomalies)
    if not df_anomalies.empty:
        df_anomalies["horodatage"] = pd.to_datetime(df_anomalies["event_time"], utc=True)
        df_anomalies["ecart"] = (df_anomalies["observed_value"]
                                 - df_anomalies["expected_value"]).round(2)

    return df_releves, pd.DataFrame(profils), pd.DataFrame(records), df_anomalies


def lire_kafka(topic, secondes, plafond=300):
    """Branche un consommateur sur les nouveaux messages du topic pendant quelques secondes."""
    consommateur = KafkaConsumer(
        topic, bootstrap_servers=BOOTSTRAP,
        auto_offset_reset="latest", enable_auto_commit=False, group_id=None,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=int(secondes * 1000))
    recus = []
    for message in consommateur:
        recus.append({"offset": message.offset, "partition": message.partition, **message.value})
        if len(recus) >= plafond:
            break
    consommateur.close()
    return pd.DataFrame(recus)


# --------------------------------------------------------------------------- graphiques

def echelle_villes(villes):
    return alt.Scale(domain=list(villes), range=SERIES[:len(villes)])


def decouper_sessions(df, trou="1min"):
    """Numerote les salves d'acquisition.

    Les releves arrivent par salves, separees par des heures ou des jours. Sans ce decoupage,
    Altair relierait la fin d'une salve au debut de la suivante par un long trait rectiligne qui
    laisserait croire a une mesure continue. Le numero de session passe en canal `detail` : la
    courbe est alors coupee entre deux salves.
    """
    if df.empty:
        return df
    df = df.sort_values(["city", "horodatage"]).copy()
    ecart = df.groupby("city")["horodatage"].diff()
    df["session"] = (ecart > pd.Timedelta(trou)).groupby(df["city"]).cumsum().fillna(0).astype(int)
    return df


def courbe(df, x, y, villes, titre_y, bandes=()):
    """Courbes par ville : trait de 2 px, points survolables, legende, infobulle."""
    couleur = alt.Color("city:N", scale=echelle_villes(villes),
                        legend=alt.Legend(title="Ville", orient="bottom", columns=6))
    # scale type="utc" : l'axe affiche les horodatages tels qu'ils sont stockes, et non convertis
    # dans le fuseau du navigateur — sinon la lecture ne correspondrait plus au tableau en dessous.
    axe_x = alt.X(x, title="heure UTC", scale=alt.Scale(type="utc"),
                  axis=alt.Axis(format="%H:%M:%S", labelAngle=-35))
    base = alt.Chart(df)
    couches = []
    for borne_basse, borne_haute, niveau in bandes:
        couches.append(alt.Chart(pd.DataFrame({"bas": [borne_basse], "haut": [borne_haute]}))
                       .mark_rect(opacity=0.08, color=STATUT[niveau])
                       .encode(y="bas:Q", y2="haut:Q"))
    couches.append(base.mark_line(strokeWidth=2).encode(
        x=axe_x, y=alt.Y(y, title=titre_y, scale=alt.Scale(zero=False)),
        color=couleur, detail="session:N"))
    couches.append(base.mark_point(size=55, filled=True, stroke="white", strokeWidth=1.2).encode(
        x=axe_x, y=y, color=couleur,
        tooltip=[alt.Tooltip("city:N", title="Ville"),
                 alt.Tooltip(x, title="Instant (UTC)", format="%d/%m %H:%M:%S"),
                 alt.Tooltip(y, title=titre_y, format=".1f")]))
    return alt.layer(*couches).properties(height=330).interactive()


def tableau(df, titre="Voir le tableau"):
    """Chaque graphique a son equivalent chiffre : un graphique seul exclut une partie des lecteurs."""
    with st.expander(titre):
        st.dataframe(df, width="stretch", hide_index=True)


# --------------------------------------------------------------------------- barre laterale

st.sidebar.title("Tableau de bord météo")
st.sidebar.caption(f"HDFS `{HDFS_WEB}`\n\nKafka `{BOOTSTRAP}`")
if st.sidebar.button("Recharger les données", width="stretch"):
    st.cache_data.clear()
    st.rerun()

releves, profils, records, anomalies = charger()

if releves.empty and profils.empty:
    st.title("Tableau de bord météo")
    st.warning("`/hdfs-data` est vide. Exécutez les exercices 7 à 13 du notebook "
               "`TP_KAFKA.ipynb`, puis rechargez cette page.")
    st.stop()

toutes_villes = sorted(set(releves.get("city", pd.Series(dtype=str)))
                       | set(profils.get("city", pd.Series(dtype=str))))
villes = st.sidebar.multiselect("Villes", toutes_villes, default=toutes_villes)
if not villes:
    st.info("Sélectionnez au moins une ville dans la barre latérale.")
    st.stop()

filtrer = lambda df: df[df["city"].isin(villes)] if not df.empty else df
releves, profils, records, anomalies = map(filtrer, (releves, profils, records, anomalies))

# --------------------------------------------------------------------------- en-tete

st.title("Météo — tableau de bord global")
st.caption("Temps réel, climatologie sur dix ans, records et anomalies. "
           "Toutes les données viennent de Kafka et de HDFS, produites par les exercices 1 à 13.")

jours_archive = int(profils["jours"].sum()) if not profils.empty else 0
colonnes = st.columns(4)
colonnes[0].metric("Relevés temps réel", f"{len(releves):,}".replace(",", " "))
colonnes[1].metric("Villes suivies", len(villes))
colonnes[2].metric("Journées d'archive", f"{jours_archive:,}".replace(",", " "))
colonnes[3].metric("Anomalies détectées", len(anomalies))

onglets = st.tabs(["Temps réel", "Climatologie", "Records", "Anomalies", "Flux Kafka"])

# --------------------------------------------------------------------------- temps reel

with onglets[0]:
    if releves.empty:
        st.info("Aucun relevé dans `/hdfs-data/{pays}/{ville}/alerts.json` — exercice 7.")
    else:
        st.subheader("Température")
        st.caption("Bandes de fond : alerte chaleur level_1 (25–35 °C) et level_2 (au-delà de 35 °C).")
        st.altair_chart(
            courbe(releves, "horodatage:T", "temperature:Q", villes, "degrés Celsius",
                   bandes=[(25, 35, "level_1"), (35, releves["temperature"].max() + 3, "level_2")]),
            width="stretch")

        st.subheader("Vitesse du vent")
        st.caption("Bandes de fond : alerte vent level_1 (10–20 m/s) et level_2 (au-delà de 20 m/s).")
        st.altair_chart(
            courbe(releves, "horodatage:T", "windspeed:Q", villes, "mètres par seconde",
                   bandes=[(10, 20, "level_1"), (20, max(25, releves["windspeed"].max() + 3), "level_2")]),
            width="stretch")

        st.subheader("Alertes par niveau")
        compte = pd.concat([
            releves.groupby("wind_alert_level").size().rename("nombre")
                   .reset_index().assign(type="vent").rename(columns={"wind_alert_level": "niveau"}),
            releves.groupby("heat_alert_level").size().rename("nombre")
                   .reset_index().assign(type="chaleur").rename(columns={"heat_alert_level": "niveau"}),
        ])
        st.caption("Les trois niveaux partagent la même échelle : `level_0` écrase les autres, "
                   "c'est précisément ce que dit la mesure — l'alerte reste l'exception.")
        barres = alt.Chart(compte).mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4,
                                            stroke="transparent", strokeWidth=2)
        encodage = dict(
            x=alt.X("niveau:N", title=None, axis=alt.Axis(labelAngle=0)),
            xOffset=alt.XOffset("type:N"),
            y=alt.Y("nombre:Q", title="nombre de relevés"),
            color=alt.Color("type:N", scale=alt.Scale(domain=["vent", "chaleur"],
                                                      range=SERIES[:2]),
                            legend=alt.Legend(title="Type d'alerte", orient="bottom")),
            tooltip=["type:N", "niveau:N", "nombre:Q"])
        st.altair_chart(
            (barres.encode(**encodage)
             # la valeur est ecrite sur chaque barre : l'information ne tient pas a la seule couleur
             + alt.Chart(compte).mark_text(dy=-7, fontSize=11).encode(
                 x=alt.X("niveau:N"), xOffset=alt.XOffset("type:N"),
                 y="nombre:Q", text="nombre:Q")
             ).properties(height=300),
            width="stretch")

        tableau(releves[["event_time", "country", "city", "temperature", "windspeed",
                         "weathercode", "wind_alert_level", "heat_alert_level"]]
                .sort_values("event_time"))

# --------------------------------------------------------------------------- climatologie

with onglets[1]:
    if profils.empty:
        st.info("Aucun profil saisonnier — exercices 11 et 12.")
    else:
        profils = profils.assign(mois_libelle=profils["mois"].map(lambda m: MOIS[m - 1]))
        ordre = alt.Sort(MOIS)

        st.subheader("Température moyenne par mois")
        st.caption("Profils calculés sur dix ans d'archives Open-Meteo.")
        couleur = alt.Color("city:N", scale=echelle_villes(villes),
                            legend=alt.Legend(title="Ville", orient="bottom", columns=6))
        st.altair_chart(
            (alt.Chart(profils).mark_line(strokeWidth=2).encode(
                x=alt.X("mois_libelle:N", title=None, sort=ordre,
                        axis=alt.Axis(labelAngle=0)),
                y=alt.Y("temp_mean:Q", title="degrés Celsius", scale=alt.Scale(zero=False)),
                color=couleur)
             + alt.Chart(profils).mark_point(size=55, filled=True, stroke="white", strokeWidth=1.2)
             .encode(x=alt.X("mois_libelle:N", sort=ordre), y="temp_mean:Q", color=couleur,
                     tooltip=[alt.Tooltip("city:N", title="Ville"),
                              alt.Tooltip("mois_libelle:N", title="Mois"),
                              alt.Tooltip("temp_mean:Q", title="Moyenne", format=".1f"),
                              alt.Tooltip("temp_mediane:Q", title="Médiane", format=".1f"),
                              alt.Tooltip("temp_q25:Q", title="Q25", format=".1f"),
                              alt.Tooltip("temp_q75:Q", title="Q75", format=".1f"),
                              alt.Tooltip("temp_std:Q", title="Écart-type", format=".2f")])
             ).properties(height=340),
            width="stretch")

        st.subheader("Probabilité d'alerte par mois")
        st.caption("Part des jours, sur dix ans, où le seuil level_1 aurait été franchi "
                   "(vent ≥ 10 m/s ou température max ≥ 25 °C).")
        st.altair_chart(
            alt.Chart(profils).mark_rect(stroke="white", strokeWidth=2).encode(
                x=alt.X("mois_libelle:N", title=None, sort=ordre,
                        axis=alt.Axis(labelAngle=0, orient="top")),
                y=alt.Y("city:N", title=None),
                # echelle sequentielle : une seule teinte, du clair au fonce
                color=alt.Color("alert_probability:Q", title="Probabilité",
                                scale=alt.Scale(scheme="blues", domain=[0, 1])),
                tooltip=[alt.Tooltip("city:N", title="Ville"),
                         alt.Tooltip("mois_libelle:N", title="Mois"),
                         alt.Tooltip("alert_probability:Q", title="Probabilité", format=".0%"),
                         alt.Tooltip("wind_mean:Q", title="Vent moyen", format=".1f")]
            ).properties(height=40 * len(villes) + 40),
            width="stretch")

        tableau(profils[["country", "city", "mois_libelle", "jours", "temp_mean", "temp_std",
                         "temp_mediane", "temp_q25", "temp_q75", "temp_min_observee",
                         "temp_max_observee", "wind_mean", "wind_std", "alert_probability"]]
                .sort_values(["city", "mois_libelle"]))

# --------------------------------------------------------------------------- records

with onglets[2]:
    if records.empty:
        st.info("Aucun record — exercice 10.")
    else:
        st.subheader("Records de la décennie")
        st.caption("Topic `weather_records`, calculés sur dix ans de données quotidiennes.")
        st.dataframe(
            records[["country", "city", "decennie_debut", "decennie_fin", "jours_analyses",
                     "jour_le_plus_chaud", "temp_max_decennie",
                     "jour_le_plus_froid", "temp_min_decennie",
                     "jour_rafale_max", "vent_max_decennie_ms",
                     "periode_pluvieuse_debut", "periode_pluvieuse_fin", "precipitations_7j_mm"]]
            .sort_values("city"),
            width="stretch", hide_index=True,
            column_config={
                "country": "Pays", "city": "Ville",
                "decennie_debut": "Du", "decennie_fin": "Au", "jours_analyses": "Jours",
                "jour_le_plus_chaud": "Jour le plus chaud",
                "temp_max_decennie": st.column_config.NumberColumn("°C max", format="%.1f"),
                "jour_le_plus_froid": "Jour le plus froid",
                "temp_min_decennie": st.column_config.NumberColumn("°C min", format="%.1f"),
                "jour_rafale_max": "Rafale maximale",
                "vent_max_decennie_ms": st.column_config.NumberColumn("m/s", format="%.2f"),
                "periode_pluvieuse_debut": "7 j les plus pluvieux (début)",
                "periode_pluvieuse_fin": "(fin)",
                "precipitations_7j_mm": st.column_config.NumberColumn("mm", format="%.1f"),
            })

        st.subheader("Amplitude thermique sur dix ans")
        amplitude = records.assign(
            amplitude=(records["temp_max_decennie"] - records["temp_min_decennie"]).round(1))
        st.altair_chart(
            alt.Chart(amplitude).mark_bar(cornerRadiusEnd=4, height=20).encode(
                x=alt.X("temp_min_decennie:Q", title="degrés Celsius"),
                x2="temp_max_decennie:Q",
                y=alt.Y("city:N", title=None,
                        sort=amplitude.sort_values("temp_max_decennie", ascending=False)["city"].tolist()),
                color=alt.Color("city:N", scale=echelle_villes(villes), legend=None),
                tooltip=[alt.Tooltip("city:N", title="Ville"),
                         alt.Tooltip("temp_min_decennie:Q", title="Minimum", format=".1f"),
                         alt.Tooltip("temp_max_decennie:Q", title="Maximum", format=".1f"),
                         alt.Tooltip("amplitude:Q", title="Amplitude", format=".1f")]
            ).properties(height=42 * len(villes) + 30),
            width="stretch")

# --------------------------------------------------------------------------- anomalies

with onglets[3]:
    if anomalies.empty:
        st.info("Aucune anomalie — exercice 13.")
    else:
        st.subheader("Anomalies par type")
        st.caption("Écart entre la mesure temps réel et le profil historique du mois "
                   "(clé `pays, ville, mois`).")
        par_type = (anomalies.groupby("anomaly_type").size().rename("nombre").reset_index()
                    .sort_values("nombre", ascending=False))
        # ordre donne en clair : dans un graphique superpose, Vega-Lite ignore un sort calcule
        # sur l'echelle discrete partagee par les couches.
        axe_y = alt.Y("anomaly_type:N", title=None, sort=par_type["anomaly_type"].tolist())
        st.altair_chart(
            (alt.Chart(par_type).mark_bar(cornerRadiusEnd=4, height=22).encode(
                x=alt.X("nombre:Q", title="nombre d'anomalies"),
                y=axe_y,
                color=alt.Color("anomaly_type:N",
                                scale=alt.Scale(domain=list(TEINTE_ANOMALIE),
                                                range=list(TEINTE_ANOMALIE.values())),
                                legend=None),
                tooltip=["anomaly_type:N", "nombre:Q"])
             + alt.Chart(par_type).mark_text(align="left", dx=8, fontSize=12).encode(
                 x="nombre:Q", y=axe_y, text="nombre:Q")
             ).properties(height=44 * len(par_type) + 30),
            width="stretch")

        st.subheader("Observé contre attendu")
        st.caption("Chaque point est une anomalie ; l'écart à la diagonale est l'amplitude du "
                   "dépassement.")
        # ordre impose : alert_frequency ne porte qu'une valeur observee (1.0), le nuage y est
        # degenere — ce n'est pas ce qu'on veut montrer en premier.
        presentes = [v for v in ("temperature", "windspeed", "alert_frequency")
                     if v in set(anomalies["variable"])]
        variable = st.radio("Variable", presentes, horizontal=True, label_visibility="collapsed")
        bloc = anomalies[anomalies["variable"] == variable]
        bornes = pd.DataFrame({"v": [min(bloc["expected_value"].min(), bloc["observed_value"].min()),
                                     max(bloc["expected_value"].max(), bloc["observed_value"].max())]})
        diagonale = alt.Chart(bornes).mark_line(strokeDash=[5, 4], color=ENCRE_2,
                                                strokeWidth=1).encode(x="v:Q", y="v:Q")
        st.altair_chart(
            (diagonale + alt.Chart(bloc).mark_point(size=90, filled=True, opacity=0.8,
                                                    stroke="white", strokeWidth=1.2).encode(
                x=alt.X("expected_value:Q", title="valeur attendue (historique)",
                        scale=alt.Scale(zero=False)),
                y=alt.Y("observed_value:Q", title="valeur observée (temps réel)",
                        scale=alt.Scale(zero=False)),
                color=alt.Color("city:N", scale=echelle_villes(villes),
                                legend=alt.Legend(title="Ville", orient="bottom", columns=6)),
                shape=alt.Shape("anomaly_type:N", legend=alt.Legend(title="Type", orient="bottom")),
                tooltip=[alt.Tooltip("city:N", title="Ville"),
                         alt.Tooltip("event_time:N", title="Instant"),
                         alt.Tooltip("observed_value:Q", title="Observé", format=".2f"),
                         alt.Tooltip("expected_value:Q", title="Attendu", format=".2f"),
                         alt.Tooltip("ecart:Q", title="Écart", format=".2f"),
                         alt.Tooltip("anomaly_type:N", title="Type")])
             ).properties(height=380).interactive(),
            width="stretch")

        tableau(anomalies[["event_time", "country", "city", "variable", "observed_value",
                           "expected_value", "ecart", "anomaly_type"]]
                .sort_values("event_time", ascending=False))

# --------------------------------------------------------------------------- flux Kafka

with onglets[4]:
    st.subheader("Lecture directe des topics")
    st.caption("Les autres onglets lisent HDFS, c'est-à-dire l'archive. Ici on branche un "
               "consommateur sur les **nouveaux** messages : relancez un producteur du notebook "
               "(exercice 3 ou 6) en parallèle pour voir arriver quelque chose.")
    gauche, milieu, droite = st.columns([2, 1, 1])
    topic = gauche.selectbox("Topic", ["weather_transformed", "weather_stream",
                                       "weather_anomalies", "weather_records"])
    secondes = milieu.slider("Durée d'écoute (s)", 3, 30, 10)
    if droite.button("Écouter", width="stretch", type="primary"):
        with st.spinner(f"Écoute de `{topic}` pendant {secondes} s…"):
            recus = lire_kafka(topic, secondes)
        if recus.empty:
            st.warning(f"Aucun message reçu sur `{topic}` pendant ces {secondes} secondes. "
                       "Le consommateur part des **nouveaux** messages : lancez un producteur, "
                       "puis réessayez.")
        else:
            st.success(f"{len(recus)} message(s) reçu(s) sur `{topic}`.")
            st.dataframe(recus, width="stretch", hide_index=True)

st.divider()
st.caption(f"Généré le {datetime.now(timezone.utc):%Y-%m-%d %H:%M UTC} · "
           f"source HDFS `{RACINE}` · broker `{BOOTSTRAP}`")
