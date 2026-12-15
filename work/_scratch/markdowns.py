# -*- coding: utf-8 -*-
"""Textes markdown inseres avant chaque cellule de code du notebook."""

AVANT = {

"config": """## Exercice 2 — Écriture d'un consommateur Kafka

1. Créer un script Python consommateur qui lit les messages depuis un topic Kafka **passé en argument**.
2. Afficher les messages reçus en temps réel.

---

### Configuration commune aux exercices 2 à 13

Le préambule de l'exercice 1 ne déclarait qu'un topic. À partir d'ici le TP en manipule cinq, écrit
dans HDFS et lance des scripts : on regroupe tout ici, une fois pour toutes.

| Constante | Rôle |
|---|---|
| `T_STREAM` | relevés bruts (exercices 1, 3, 6) |
| `T_TRANSFORMED` | relevés enrichis des niveaux d'alerte (exercice 4) |
| `T_HISTORY` | séries historiques sur 10 ans (exercice 9) |
| `T_RECORDS` | records climatiques (exercice 10) |
| `T_ANOMALIES` | anomalies temps réel (exercice 13) |

Deux accès à HDFS cohabitent, et c'est voulu : **WebHDFS** (`http://namenode:9870`) pour les écritures
faites depuis le driver Python, **le protocole RPC** (`hdfs://namenode:9000`) pour celles que fait Spark.

`executer()` affiche la sortie d'un script au fil de l'eau plutôt qu'à la fin : c'est ce qui permet de
voir les messages défiler « en temps réel » depuis une cellule.

**Cette cellule doit être exécutée avant toutes les suivantes.** Elle se place dans `work/` avec
`os.chdir` : le répertoire courant du noyau dépend du client — JupyterLab démarre dans le dossier du
notebook, VS Code connecté à un serveur distant démarre à la racine de ce serveur. Sans ce `chdir`, les
`%%writefile scripts/...` des exercices 2, 3, 6, 7 et 9 échouent sur un `FileNotFoundError`.""",

"remise_a_zero": """### Remise à zéro (facultatif)

Toutes les cellules du notebook sont rejouables sans effet de bord : les créations de topic rattrapent
`TopicAlreadyExistsError`, les écritures HDFS sont en écrasement, les requêtes Spark ont un checkpoint.

Cette cellule sert uniquement à repartir d'un état vierge — par exemple pour que les comptages affichés
correspondent exactement à un seul passage. Passer `REMISE_A_ZERO` à `True` efface **les cinq topics, tout
`/hdfs-data` et les checkpoints**.""",

"ex2_script": """### 1. Le script consommateur

`%%writefile` écrit la cellule sur disque au lieu de l'exécuter : le livrable de l'exercice est bien un
**script autonome**, lançable depuis un terminal, et pas seulement une cellule.

Le topic est un argument positionnel, conformément à l'énoncé. Trois options complètent l'usage :

- `--duree` : arrêt après N secondes sans nouveau message, sinon le script tourne sans fin (correct pour
  un vrai consommateur, mais une cellule de notebook ne reprendrait jamais la main) ;
- `--depuis-debut` : relire tout le topic plutôt que les seuls nouveaux messages ;
- `print(..., flush=True)` : sans `flush`, Python mettrait la sortie en tampon et les messages
  apparaîtraient d'un bloc à la fin — le « temps réel » demandé serait perdu.""",

"ex2_run": """### 2. Affichage des messages reçus

On relit depuis le début pour retrouver le `{"msg": "Hello Kafka"}` de l'exercice 1.""",

"ex3_script": """## Exercice 3 — Streaming de données météo en direct

1. Écrire un producteur `current_weather` qui interroge l'API Open-Meteo pour une **latitude/longitude**
   passée en argument.
2. Envoyer les données reçues dans le topic `weather_stream`.

### Le script producteur

Deux horodatages cohabitent dans chaque message, et la distinction compte pour la suite :

- **`api_time`** : l'instant du relevé selon Open-Meteo. Il est *arrondi à l'heure* — deux appels à cinq
  secondes d'intervalle renvoient la même valeur.
- **`event_time`** : l'instant d'émission du message, à la seconde. C'est lui qui servira d'axe de temps
  aux fenêtres Spark de l'exercice 5 ; avec `api_time`, tous les relevés d'une même heure tomberaient
  dans la même fenêtre.

L'option `--bruit` est un **artifice de démonstration** : elle ajoute un aléa autour de la mesure réelle
pour que les trois niveaux d'alerte apparaissent. Elle reste à zéro ici ; l'exercice 6 s'en servira.""",

"ex3_run": """### Envoi des relevés

Paris (48.8534, 2.3488), six relevés espacés de dix secondes — de quoi étaler les horodatages sur une
minute et rendre les fenêtres glissantes de l'exercice 5 lisibles. Compter une cinquantaine de secondes.""",

"ex3_verif": """### Vérification : relecture du topic

Le script de l'exercice 2 sert de contrôle. On y retrouve le `Hello Kafka` de l'exercice 1 **et** les
relevés : un topic Kafka est un journal, les messages de formats différents y coexistent sans gêne.""",

"spark_session": """## Exercice 4 — Transformation des données et détection d'alertes

1. Traiter le flux `weather_stream` en temps réel avec **Spark**.
2. Produire un topic `weather_transformed` contenant les alertes de vent et de chaleur.
3. Ajouter les colonnes `event_time`, `temperature`/`windspeed` transformés, `wind_alert_level` et
   `heat_alert_level`.

### La session Spark

Une seule session pour tout le notebook. Elle vise le **cluster de la pile**
(`spark://spark-master:7077`), pas `local[*]` : le driver est le notebook, l'exécution se fait sur
`spark-worker`. Le connecteur `spark-sql-kafka` est déjà dans l'image, rien à télécharger.

`spark.sql.session.timeZone = UTC` aligne Spark sur les horodatages des messages, qui sont tous en UTC.
Sans cela, `collect()` et `toPandas()` décaleraient les instants d'une heure sans prévenir.""",

"ex4_schema": """### Schéma et fonction de transformation

`from_json` a besoin d'un schéma explicite : en streaming, Spark ne peut pas lire le flux à l'avance
pour l'inférer.

Trois points dans `transformer()` :

1. **Le message `Hello Kafka` de l'exercice 1 est écarté.** Il ne porte aucune mesure ; `from_json` le
   rend en colonnes nulles, le filtre sur `temperature` s'en débarrasse.
2. **La conversion du vent.** C'est le « transformés si nécessaire » de l'énoncé : Open-Meteo renvoie des
   **km/h**, les seuils du sujet sont en **m/s**. Sans la division par 3,6, un vent de 15 km/h (3 m/s,
   une brise) serait classé `level_1`.
3. **La même fonction sert au batch et au streaming.** Elle est appliquée ci-dessous à une lecture batch
   pour inspecter le résultat, puis telle quelle au flux dans la cellule suivante.

Seuils, repris de l'énoncé : vent `< 10` → `level_0`, `10–20` → `level_1`, `> 20` → `level_2` ;
température `< 25` → `level_0`, `25–35` → `level_1`, `> 35` → `level_2`.""",

"ex4_stream": """### La requête de streaming

`trigger(availableNow=True)` traite tout ce qui est disponible dans le topic, puis s'arrête. C'est ce qui
rend la cellule utilisable dans un notebook : une requête continue garderait la main indéfiniment et
monopoliserait les cœurs du worker pour les exercices suivants. En production on écrirait
`.trigger(processingTime="10 seconds")` — le reste du code ne changerait pas.

Le `checkpointLocation` mémorise les offsets déjà traités. Conséquence directe : **relancer la cellule
ne réécrit pas les anciens messages**, elle ne traite que les nouveaux.""",

"ex4_verif": """### Vérification : contenu de `weather_transformed`

On relit le topic produit en batch. `country`/`city` valent encore `inconnu`/`inconnue` : le producteur
de l'exercice 3 ne connaît que des coordonnées. L'exercice 6 corrige cela.""",

"ex5_agregats": """## Exercice 5 — Agrégats en temps réel avec Spark

**But :** calculer des agrégats en temps réel sur des fenêtres glissantes.

1. Fenêtre glissante (1 ou 5 minutes) sur le flux `weather_transformed`.
2. Métriques : nombre d'alertes `level_1`/`level_2` par type, moyenne/min/max de température, nombre
   total d'alertes par ville ou pays.

### La requête fenêtrée

`window(event_time, "5 minutes", "1 minute")` : des fenêtres de **5 minutes** qui redémarrent **toutes
les minutes**. Chaque relevé appartient donc à cinq fenêtres — c'est la définition d'une fenêtre
glissante, et la raison pour laquelle le tableau ci-dessous compte plus de lignes que de villes.

Le **watermark** borne l'état gardé en mémoire : au-delà de 10 minutes de retard, un message arrivé
tardivement n'est plus rattaché à sa fenêtre. Sans lui, Spark devrait conserver toutes les fenêtres
depuis le début, indéfiniment.

Le sink `memory` expose le résultat comme une table SQL temporaire, interrogeable dans les cellules
suivantes.""",

"ex5_detail": """### Détail par fenêtre et par ville""",

"ex5_par_pays": """### Agrégation par pays

La même table `memory`, regroupée au niveau du pays : le « nombre total d'alertes par ville **ou** pays »
de l'énoncé. `requete5.stop()` libère les cœurs du worker pour la suite.""",

"ex6_geocodage": """## Exercice 6 — Extension du producteur

1. API de géocodage : <https://open-meteo.com/en/docs/geocoding-api?name=paris>
2. Modifier les producteurs pour accepter **la ville et le pays** comme arguments.
3. Chaque message doit inclure ces informations, pour permettre le partitionnement HDFS et les agrégats
   par région.

### Le géocodage

Le paramètre `pays` lève les homonymies (il existe une dizaine de Paris dans le monde).

Les noms sont demandés en **anglais** : ils serviront de noms de dossiers HDFS à l'exercice 7, et on les
préfère sans accents.

Les six villes retenues sont réparties sur le globe à dessein. En décembre, l'hémisphère sud fournit les
fortes chaleurs et l'Atlantique nord les vents soutenus : les trois niveaux d'alerte ont des chances
d'apparaître sur des données réelles.""",

"ex6_script": """### Le producteur étendu

Même structure qu'à l'exercice 3, avec deux différences :

- la ville et le pays remplacent les coordonnées, le géocodage fait la traduction ;
- **la clé Kafka vaut `pays/ville`**. Kafka répartit les messages par hachage de clé : tous les relevés
  d'une ville atterrissent dans la même partition, dans l'ordre. C'est ce que demande le point 3 de
  l'énoncé, et c'est ce qui rend possible le partitionnement HDFS de l'exercice 7.""",

"ex6_run": """### Six villes en parallèle

Chaque producteur interroge l'API **une seule fois** puis rejoue sa mesure dix fois avec un aléa : six
appels réseau au total, pas soixante.

`--bruit 12` est assumé comme un artifice : sans lui, les relevés réels d'un même jour ne déclencheraient
probablement pas les niveaux `level_1` et `level_2`, et les exercices 8 et 13 n'auraient rien à montrer.
Les valeurs restent centrées sur la mesure réelle de chaque ville.

Compter une cinquantaine de secondes.""",

"ex6_relance": """### Repasser les exercices 4 et 5 sur les nouveaux messages

Le checkpoint fait son travail : seuls les 60 nouveaux relevés sont transformés, les anciens ne sont pas
réécrits. Le tableau montre que `country` et `city` sont désormais renseignés, et que les deux types
d'alerte se déclenchent.""",

"ex7_script": """## Exercice 7 — Stockage dans HDFS organisé

1. Écrire un consommateur Kafka qui lit `weather_transformed`.
2. Sauvegarder les alertes dans HDFS, structure `/hdfs-data/{country}/{city}/alerts.json`.

### Le consommateur-déverseur

Deux choix à signaler :

- **Le fichier contient tous les relevés, pas seulement les alertes.** Chaque ligne porte ses deux
  niveaux ; n'y garder que les `level_1`/`level_2` priverait l'exercice 8 des courbes de température et
  de vent, qu'il demande explicitement. L'option `--alertes-seulement` applique la lecture stricte.
- **Les espaces des noms de pays deviennent des `_`** (`United_Arab_Emirates`). HDFS les accepterait,
  mais les motifs glob de Spark (`/hdfs-data/*/*/alerts.json`) s'en accommodent mal.

Le script relit le topic depuis le début et réécrit les fichiers : il est **idempotent**, on peut le
relancer sans dupliquer de lignes.""",

"ex7_run": """### Exécution""",

"ex7_verif": """### L'arborescence obtenue""",

"ex8_style": """## Exercice 8 — Visualisation et agrégation des logs météo

Consommer les logs HDFS et implémenter les visualisations suivantes :

- évolution de la température au fil du temps ;
- évolution de la vitesse du vent ;
- nombre d'alertes vent et chaleur par niveau ;
- code météo le plus fréquent par pays.

### Les conventions graphiques

Deux palettes, pour deux rôles distincts :

- **catégorielle** (une ville = une teinte, affectation fixe, jamais recyclée) pour les courbes ;
- **de statut** (vert / ambre / rouge) pour les niveaux d'alerte, qui sont un état ordonné et non une
  série.

Les niveaux d'alerte ne reposent jamais sur la seule couleur : chaque barre porte sa valeur, et chaque
courbe est doublée d'un tableau chiffré.""",

"ex8_lecture": """### Relecture des logs depuis HDFS

Spark lit directement le motif `/hdfs-data/*/*/alerts.json`, en protocole RPC cette fois.

Les trois relevés sans ville de l'exercice 3 sont écartés. Et seules des colonnes **déjà formatées** sont
transportées vers pandas : transporter un horodatage brut exposerait au décalage de fuseau entre la
session Spark et le processus Python.""",

"ex8_fig1": """### Évolution de la température""",

"ex8_fig2": """### Évolution de la vitesse du vent

Graphique distinct de celui de la température, et non un second axe sur le même : deux échelles sur une
figure se lisent mal et laissent croire à des croisements qui n'existent pas.""",

"ex8_fig3": """### Alertes par niveau""",

"ex8_fig4": """### Code météo le plus fréquent par pays

`row_number()` sur une fenêtre partitionnée par pays : on garde le code le mieux représenté, en
départageant les ex æquo par le code le plus petit.""",

"ex9_script": """## Exercice 9 — Récupération de séries historiques longues

- Télécharger des données météo sur **10 ans** pour une ville donnée via l'API archive
  (<https://archive-api.open-meteo.com/>).
- Stocker les données brutes dans Kafka (`/hdfs-data/{country}/{city}/weather_history_raw`) et
  sauvegarder dans HDFS.

### Le chargeur d'historique

L'énoncé mentionne à la fois Kafka et un chemin HDFS : le script fait les deux, vers le topic
`weather_history_raw` **et** vers `/hdfs-data/{country}/{city}/weather_history_raw/daily.json`.

Trois détails :

- **L'archive accuse quelques jours de retard** ; la fenêtre s'arrête une semaine avant aujourd'hui.
- **L'envoi Kafka est groupé** (`linger_ms`, `batch_size`, un seul `flush` final). Attendre l'accusé de
  réception de chacun des 3 652 messages prendrait plusieurs minutes.
- **L'API limite le débit.** Une reprise avec attente doublante rattrape les réponses `429`.""",

"ex9_run": """### Chargement des six villes

**En série, pas en parallèle** : six requêtes simultanées sur l'API archive déclenchent un `429`.
Compter une à deux minutes.""",

"ex9_verif": """### Vérification

Même conversion km/h → m/s qu'à l'exercice 4, pour que les seuils restent comparables entre le temps réel
et l'historique.""",

"ex10_records": """## Exercice 10 — Détection des records climatiques locaux

- Job Spark analysant HDFS pour chaque ville : le **jour le plus chaud** et **le plus froid** de la
  décennie, la **rafale de vent la plus forte**, la **période la plus pluvieuse**.
- Émettre ces records dans Kafka (`/hdfs-data/{country}/{city}/weather_records`) pour exploitation par un
  dashboard.

### Le calcul

Les trois premiers records sont des extremums : `row_number()` sur une fenêtre partitionnée par ville.

La « période la plus pluvieuse » demande autre chose — une période n'est pas un jour. On calcule un
**cumul glissant sur 7 jours** (`rowsBetween(-6, 0)`), puis on retient la semaine de cumul maximal.""",

"ex10_publication": """### Publication dans Kafka et HDFS""",

"ex11_profils": """## Exercice 11 — Climatologie urbaine (profils saisonniers)

- Avec Spark, regrouper les données historiques **par mois** pour chaque ville.
- Calculer : température moyenne par mois, moyenne de vitesse du vent, probabilité d'alerte
  (`level_1` ou `level_2`).
- Stocker les résultats dans HDFS sous `/hdfs-data/{country}/{city}/seasonal_profile/`.

### Le profil mensuel

La « probabilité d'alerte » est la fraction de jours de ce mois, sur dix ans, où le seuil `level_1` aurait
été franchi — vent quotidien maximal ≥ 10 m/s, ou température maximale ≥ 25 °C. Les deux composantes sont
gardées séparément en plus de leur union, elles serviront à l'exercice 13.""",

"ex12_validation": """## Exercice 12 — Validation et enrichissement des profils saisonniers

- Vérifier que chaque ville/pays possède un profil complet sur **12 mois**, détecter les valeurs
  manquantes.
- Vérifier que les valeurs sont réalistes : température entre `-50 °C` et `+60 °C`, vent entre `0` et
  `60 m/s`.
1. **Statistiques de dispersion** : écart-type pour température et vent, valeurs min et max observées par
   mois.
2. **Enrichissement** : médiane, quantiles Q25 et Q75 pour des seuils dynamiques.
3. **Sauvegarde** sous `/hdfs-data/{country}/{city}/seasonal_profile_enriched/{year}/profile.json`.

### Calcul et contrôles

`percentile_approx` calcule médiane et quantiles en une passe, sans tri global — à l'échelle de 22 000
lignes la différence ne se voit pas, à l'échelle d'un vrai historique si.

L'écart-type est ce qui manquait à l'exercice 11 : avec lui, l'exercice 13 pourra qualifier une valeur
d'anormale par rapport à la **variabilité** du mois, et non seulement à sa moyenne.""",

"ex12_sauvegarde": """### Sauvegarde des profils enrichis

Un document JSON par ville, et non une ligne par mois : le chemin imposé se termine par un nom de fichier
(`profile.json`), pas par un dossier. Les douze mois sont donc imbriqués dans un tableau `months`,
accompagnés du verdict de validation et des bornes de contrôle appliquées.""",

"ex13_reference": """## Exercice 13 — Détection d'anomalies climatiques (Batch vs Speed)

- **Ingestion** : lire en temps réel `weather_transformed`, charger depuis HDFS les profils saisonniers.
- **Jointure Batch vs Speed** : clé `{country, city, month}`, colonnes de référence `temp_mean`,
  `wind_mean`, `alert_probabilities`.
- **Seuils** : anomalie de température si l'écart dépasse ±5 °C ; anomalie de vent si la vitesse dépasse
  de 2 écarts-types la moyenne historique ; alertes, si l'écart de fréquence est significatif.
- **Détection en streaming** avec Spark, champs `is_anomaly` et `anomaly_type`, métadonnées `event_time`,
  `city`, `country`, `variable`, `observed_value`, `expected_value`.
- **Publication** dans le topic `weather_anomalies` et dans
  `/hdfs-data/{country}/{city}/anomalies/{year}/{month}/anomalies.json`.

### Le côté « batch » : la ligne de référence

Les profils enrichis de l'exercice 12 sont relus depuis HDFS. `multiLine` est nécessaire : ce sont des
documents JSON indentés, pas du JSON Lines. `explode` déplie le tableau `months` en une ligne par mois.

72 lignes au total — assez petit pour tenir en mémoire, donc diffusable à tous les exécuteurs.""",

"ex13_detection": """### Le côté « speed » : la jointure et les seuils

`F.broadcast(reference)` fait une **jointure flux–table diffusée** : chaque exécuteur garde la référence
en mémoire, aucun brassage réseau. C'est le schéma habituel quand le côté batch est petit et le côté
speed illimité.

Les trois règles de l'énoncé sont écrites comme trois candidats par relevé, rassemblés dans un tableau
puis dépliés par `explode` — un seul parcours du flux, une ligne de sortie par anomalie réellement
détectée :

| variable | règle | `anomaly_type` |
|---|---|---|
| `temperature` | \\|observé − `temp_mean`\\| > 5 °C | `heat_wave` ou `cold_spell` |
| `windspeed` | observé > `wind_mean` + 2 × `wind_std` | `wind_burst` |
| `alert_frequency` | alerte réelle alors que l'historique la donne à moins de 10 % | `unexpected_alert` |

La troisième règle traduit « écart de fréquence significatif » à l'échelle d'un message : une alerte qui
se déclenche là où dix ans d'archives la rendent rare.

`foreachBatch` sert les deux destinations en un seul parcours du micro-batch — Kafka d'abord, puis HDFS,
découpé par année et par mois comme l'exige le chemin.""",

"ex13_verif": """### Vérification""",

"ex14_gabarit": """## Exercice 14 — Frontend global de visualisation météo

> Numéroté « Exercice 13 » une seconde fois dans le PDF.

Créer une interface web qui regroupe **tous les dashboards et visualisations** issus des exercices
précédents (temps réel, historique, comparaisons et anomalies).

### Le gabarit HTML

Une page autonome : aucun CDN, aucune dépendance, les graphiques sont du SVG dessiné à la main. Elle
s'ouvre hors ligne et reste lisible une fois le TP rendu.

Ce qu'elle reprend : les relevés temps réel (exercices 4 et 7), la climatologie sur dix ans
(exercices 11 et 12), les records (exercice 10) et les anomalies (exercice 13).

Côté lecture : viseur et infobulle au survol des courbes, légende, **thème sombre** suivant le réglage du
système, et un bouton « Voir le tableau » sous chaque graphique — un graphique sans équivalent chiffré
exclut une partie des lecteurs.

Les données ne sont pas écrites ici : le gabarit porte un marqueur `%%DONNEES%%` que la cellule suivante
remplace.""",

"ex14_donnees": """### Rassemblement des données

Quatre jeux de données, issus de quatre exercices différents, réunis en un seul objet JSON.""",

"ex14_page": """### Génération de la page""",

"ex14_affichage": """### Affichage

La page est aussi un fichier à part entière : `work/dashboard.html`, ouvrable directement dans un
navigateur, ou depuis JupyterLab par un clic droit → *Open With* → *HTML Viewer*.""",
}

FIN = """---

## Ce qui a été produit

### Topics Kafka

| Topic | Contenu | Exercice |
|---|---|---|
| `weather_stream` | relevés bruts Open-Meteo | 1, 3, 6 |
| `weather_transformed` | relevés + `wind_alert_level` / `heat_alert_level` | 4 |
| `weather_history_raw` | 10 ans de données quotidiennes | 9 |
| `weather_records` | records climatiques de la décennie | 10 |
| `weather_anomalies` | écarts temps réel / profil historique | 13 |

### Arborescence HDFS

```
/hdfs-data/{country}/{city}/
├── alerts.json                                  exercice 7
├── weather_history_raw/daily.json               exercice 9
├── weather_records/records.json                 exercice 10
├── seasonal_profile/                            exercice 11
├── seasonal_profile_enriched/{year}/profile.json exercice 12
└── anomalies/{year}/{month}/anomalies.json      exercice 13
```

### Scripts autonomes (`work/scripts/`)

| Script | Exercice | Usage |
|---|---|---|
| `consumer.py` | 2 | `python scripts/consumer.py <topic> [--duree N] [--depuis-debut]` |
| `producer_current.py` | 3 | `python scripts/producer_current.py <lat> <lon> [--repetitions N]` |
| `producer_city.py` | 6 | `python scripts/producer_city.py --ville Paris --pays France` |
| `hdfs_sink.py` | 7 | `python scripts/hdfs_sink.py [--alertes-seulement]` |
| `history_loader.py` | 9 | `python scripts/history_loader.py --ville Paris --annees 10` |

Et `work/dashboard.html`, la page de l'exercice 14.

### Deux points assumés

- **L'option `--bruit` des producteurs.** Elle ajoute un aléa autour de la mesure réelle pour que les
  niveaux `level_1` et `level_2` apparaissent le jour de l'exécution. Sans elle, les relevés réels de six
  villes un jour donné ne déclencheraient pas forcément d'alerte, et les exercices 8 et 13 n'auraient rien
  à montrer. Les relevés restent ceux d'Open-Meteo ; seul l'écart autour d'eux est simulé.
- **`trigger(availableNow=True)` au lieu d'une requête continue.** Chaque requête de streaming traite ce
  qui est disponible puis rend la main — sinon la cellule ne se terminerait jamais et les deux cœurs du
  worker resteraient pris. Passer en production se résume à écrire
  `.trigger(processingTime="10 seconds")` et à ne pas appeler `awaitTermination()` : la logique de
  transformation, de fenêtrage et de jointure est déjà celle d'un flux continu.

### Arrêter la session

```python
spark.stop()
```
"""
