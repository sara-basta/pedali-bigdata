# Pedali.ma – Plateforme Big Data

Projet *Écosystème Big Data 2* (EMSI, 5ème année), réalisé en binôme par **Sara Basta** et
**Siham Chaouy**.

Pedali.ma est un service fictif de vélos et trottinettes en libre-service (Casablanca, Rabat,
Marrakech, Tanger). La plateforme analyse les trajets entre stations avec Spark, Kafka,
MinIO, Delta Lake, GraphX et GraphFrames.

```
producer.py → Kafka (topic trips) → Spark Structured Streaming → MinIO : Bronze (JSON) → Silver (Parquet) → Gold (Delta)
                                                                       → GraphFrames (PySpark) / GraphX (Scala)
```

## Avancement

| Partie | Contenu | Script | État |
|---|---|---|---|
| 1 | Cluster Docker, SparkSession, positionnement | `notebooks/p1_cluster.py` | ✅ Jalon 1 |
| 2 | Batch SparkCore (RDD) | `notebooks/p2_rdd.py` | ✅ Jalon 1 |
| 3 | Spark SQL et DataFrames, Silver Parquet | `notebooks/p3_dataframes.py` | ✅ Jalon 1 |
| 4 | Structured Streaming depuis Kafka, Bronze, watermark | `notebooks/p4_streaming.py` | ✅ Jalon 2 |
| 5 | Pipeline de production : Silver Parquet, Gold Delta, reprise | `notebooks/p5_pipeline.py` | ✅ Jalon 2 |
| 6 | Graphe stations–trajets : GraphFrames et GraphX | `notebooks/p6_graphframes.py`, `graphx/GraphAnalysis.scala` | ✅ Jalon 2 |

| Rapport | PDF | Source |
|---|---|---|
| Jalon 1 (Parties 1 à 3, 22/11/2026) | [`report/rapport.pdf`](report/rapport.pdf) | `report/rapport.tex` |
| Jalon 2 (Parties 4 à 6, 20/12/2026) | [`report/rapport_jalon2.pdf`](report/rapport_jalon2.pdf) | `report/rapport_jalon2.tex` |

Pas à pas détaillé du jalon 2 (terminaux, ce qu'il faut voir, captures) :
[`GUIDE_JALON2.md`](GUIDE_JALON2.md).

## Versions

| Composant | Version |
|---|---|
| Python (driver et executors) | 3.11 |
| Spark / PySpark | 3.5.3 (Scala 2.12, Java 17) |
| Kafka | 3.8.0 (mode KRaft, sans ZooKeeper) |
| MinIO | `bitnamilegacy/minio:2025.7.23` (il n'y a plus d'image officielle MinIO) |
| Console MinIO | `bitnamilegacy/minio-object-browser:2.0.2` |
| Connecteur S3A | `hadoop-aws:3.3.4` + `aws-java-sdk-bundle:1.12.262` |
| Connecteur Kafka | `spark-sql-kafka-0-10_2.12:3.5.3` |
| Delta Lake | `delta-spark_2.12:3.2.1` |
| GraphFrames | `graphframes:graphframes:0.8.4-spark3.5-s_2.12` (dépôt spark-packages) |
| Dépendances Python | `docker/spark/requirements.txt` (pyspark, jupyterlab, pandas, pyarrow, kafka-python, matplotlib) |

Les jars Java (S3A, Kafka, Delta, GraphFrames) ne sont pas dans l'image. Spark les télécharge
au premier lancement via `spark.jars.packages`, défini dans `notebooks/pedali_common.py`.
Ce premier lancement demande donc un accès Internet. Le module Python `graphframes` est
contenu dans le jar GraphFrames : aucun `pip install` n'est nécessaire.

## Prérequis

- Docker Desktop (ou Docker Engine + Compose v2), avec **au moins 6 Go de RAM** pour les
  conteneurs (8 Go conseillés pour la Partie 5 avec ses 4 requêtes streaming).
- Ports libres : 8080–8082, 8888, 4040, 9000, 9001, 9094.
- Rien à installer sur la machine hôte : tous les scripts tournent dans le conteneur `jupyter`.
- Pour le rapport : une distribution LaTeX à jour (MiKTeX, TeX Live) ou Overleaf.

## Arborescence

```
docker-compose.yml          Kafka, Spark Master + 2 Workers, MinIO (+ console), Jupyter
docker/spark/               image Spark/Jupyter (Dockerfile + requirements.txt)
data/                       stations.json (référentiel officiel, JSONL) et trips_history.jsonl (généré, non versionné)
producer/
  producer.py               générateur officiel de l'énoncé (--mode file / --mode kafka), non modifié
  inject_events.py          événements de démonstration : retards (watermark, P4) et poussoir (P5)
  replay_history.py         rejoue trips_history.jsonl dans le topic trips_replay (cohérence P5)
  upload_to_minio.py        copie un fichier local dans le bucket lake
  gen_fake_history.py       générateurs de secours du jalon 1 (remplacés par producer.py)
  gen_fake_stations.py
notebooks/
  pedali_common.py          SparkSession (Master + S3A/MinIO), chemins du lake, schémas, outils checkpoint/Kafka
  p1_cluster.py … p6_graphframes.py
graphx/
  GraphAnalysis.scala       Partie 6 – GraphX
  run_graphx.sh             commande spark-shell complète (cluster, S3A, UTF-8)
report/
  rapport.tex / .pdf        rapport du jalon 1
  rapport_jalon2.tex / .pdf rapport du jalon 2
  captures/                 captures Spark UI, MinIO, consoles
  sorties/                  sorties brutes (p2 à p6, inspections P5, progress JSON, temps GraphX/GraphFrames)
GUIDE_JALON2.md             pas à pas du jalon 2
```

Organisation du bucket `lake` :

```
lake/
  bronze/history/            trips_history.jsonl (P2, P3)        bronze/ref/stations.json
  bronze/trips_raw/          JSON bruts lus dans Kafka (P4)
  silver/trips_history/      Parquet, partitionné par city (P3, source de la P6)
  silver/trips_clean/        Parquet enrichi, partitionné par city et date (P5)
  gold/kpi_city_10min/       Delta : fenêtre tumbling 10 min (P5)
  gold/kpi_city_sliding_10min_5min/, gold/kpi_user_sessions/   Delta (P5)
  gold/graph_analysis/       result_type=<type>/city=<ville>/ (P6 GraphFrames)
  gold/graph_export/         sommets / arêtes pour GraphX       gold/graphx_results/   (P6 GraphX)
  checkpoints/               p4_*, p5/{silver,tumbling,sliding,session}, p6_graphframes
```

## Démarrage

```bash
docker compose up -d --build
docker compose ps -a
```

Tous les services doivent être `running`, `kafka-init` en `exited (0)` : il a créé le topic
`trips` (3 partitions). MinIO crée le bucket `lake` au démarrage.

| Interface | URL |
|---|---|
| Spark Master | http://localhost:8080 |
| Spark UI de l'application en cours | http://localhost:4040 (n'existe que pendant l'exécution d'un script) |
| Jupyter Lab | http://localhost:8888 |
| Console MinIO (`minioadmin` / `minioadmin`) | http://localhost:9001 |

Pour changer les identifiants MinIO, copier `.env.example` en `.env`.

> **Important :** lancer les scripts PySpark avec `python`, **pas avec `spark-submit`**. Les
> jars sont déclarés dans `SparkSession.builder` (`spark.jars.packages`). Ce réglage n'est pris
> en compte que si c'est PySpark qui démarre la JVM. Avec `spark-submit`, S3A est introuvable
> (`ClassNotFoundException: S3AFileSystem`). Seul GraphX passe par `spark-shell --packages`.

> **Un seul script Spark à la fois** : chaque application réserve les 4 cœurs du cluster
> (`spark.cores.max=4`) ; une deuxième application reste en attente (`WAITING`).

## Données

Depuis le jalon 2, l'historique et le référentiel viennent du `producer.py` et du
`stations.json` **officiels** (scénarios injectés pour la Partie 6). Le générateur est
déterministe (graine 42).

```bash
docker exec -it jupyter python producer/producer.py --mode file --n 50000 --stations data/stations.json --output data/trips_history.jsonl
docker exec -it jupyter python producer/upload_to_minio.py
docker exec -it jupyter python producer/upload_to_minio.py data/stations.json lake/bronze/ref/stations.json
```

## Jalon 1 – Parties 1 à 3

```bash
docker exec -it jupyter python notebooks/p1_cluster.py      # version, master, defaultParallelism = 4, 2 executors
docker exec -it jupyter python notebooks/p2_rdd.py          # CA, durée moyenne, top 5, lineage (Entrée pour finir)
docker exec -it jupyter python notebooks/p3_dataframes.py   # DataFrame + SQL, jointure, UDF, Silver, explain(True)
```

`p3_dataframes.py` lit `stations.json` avec `read_stations()` (tableau JSON ou un objet par
ligne). L'ancienne lecture `multiLine` ne lisait qu'**une** station du fichier officiel (JSONL).

### Résultats de référence (jeu officiel, `--n 50000`)

50 000 lignes lues, 400 stations, **15 612 trajets terminés** distincts, 49 040 lignes en
Silver (`silver/trips_history`).

| Ville | Trajets terminés | CA (MAD) |
|---|---:|---:|
| Casablanca | 5 843 | 111 883,46 |
| Marrakech | 3 568 | 58 128,99 |
| Rabat | 3 378 | 56 013,93 |
| Tanger | 2 823 | 45 385,42 |

Top 5 des stations de départ : S-MAR-002, S-MAR-004, S-MAR-005 (la boucle touristique),
S-CAS-001, S-MAR-001. Le rapport du jalon 1 (22/11) avait été produit avec les générateurs de
secours : ses chiffres (14 370 trajets) diffèrent pour cette raison.

## Jalon 2 – Parties 4 à 6

### Partie 4 – Structured Streaming depuis Kafka

```bash
# T1 : flux temps réel (~20 événements/s, clé = trip_id)
docker exec -it jupyter python producer/producer.py --mode kafka --rate 20 --bootstrap kafka:9092 --stations data/stations.json
# T2 : 4 requêtes (console append, Bronze JSON, comptage complete, fenêtre 2 min + watermark 10 min)
docker exec -it -e P4_RESET=1 -e P4_TIMEOUT_S=1200 jupyter python notebooks/p4_streaming.py
# T3 : démonstration du watermark (événements en retard de 15 et 5 min)
docker exec -it jupyter python producer/inject_events.py late --minutes 15 5
```

Variables utiles : `P4_STARTING_OFFSETS` (latest/earliest), `P4_TRIGGER`, `P4_TIMEOUT_S`,
`P4_WM_MODE` (update/append/complete), `P4_WINDOW`, `P4_RESET=1` (efface les checkpoints P4).
Chaque `lastProgress` est enregistré dans `report/sorties/p4_progress.jsonl`.

**Résultats de référence (12/12/2026) :**
- 120 micro-batches en 20 min (trigger 10 s), ~194 lignes par batch, 0,6 à 2 s par batch ;
- l'événement en retard de **5 min** entre dans sa fenêtre ; celui en retard de **15 min** est
  écarté par la requête fenêtrée mais compté par le comptage *complete* (sans watermark) ;
- **286 lignes** écartées par le watermark en 20 min (retards naturels du producteur + démo),
  0 pour les requêtes sans watermark ;
- relancé sans `P4_RESET`, le comptage reprend son état depuis le checkpoint.

### Partie 5 – Silver Parquet, Gold Delta, reprise après panne

```bash
# T1 : producteur accéléré (fenêtres de 10 min fermées en ~2 min réelles) ; ne pas le relancer pendant la P5
docker exec -it jupyter python producer/producer.py --mode kafka --rate 20 --speed 10 --bootstrap kafka:9092 --stations data/stations.json
# T2 : pipeline (Ctrl+C -> arrêt propre puis inspection automatique)
docker exec -it -e P5_RESET=1 jupyter python notebooks/p5_pipeline.py
docker exec -it jupyter python notebooks/p5_pipeline.py                   # redémarrage depuis le checkpoint
docker exec -it jupyter python notebooks/p5_pipeline.py inspect           # relectures batch seules
```

Cohérence sur l'historique complet (topic dédié `trips_replay`) :

```bash
docker exec -it jupyter python producer/replay_history.py
docker exec -it -e P5_TOPIC=trips_replay -e P5_RESET=1 -e P5_QUERIES=silver,tumbling jupyter python notebooks/p5_pipeline.py
# quand les batches affichent entrée=0 : événement poussoir pour fermer les dernières fenêtres
docker exec -it jupyter python producer/inject_events.py push --at 2026-11-16T12:00:00Z --topic trips_replay
```

Consumer groups (Spark n'y committe pas ses offsets ; l'inspection recopie ceux du checkpoint
Silver dans le groupe miroir `pedali-p5-checkpoint`) :

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group pedali-p5-checkpoint
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic trips
```

Variables utiles : `P5_TOPIC`, `P5_STARTING_OFFSETS`, `P5_MAX_OFFSETS` (5000),
`P5_TRIGGER` (30 s), `P5_WATERMARK` (10 min), `P5_QUERIES`, `P5_TIMEOUT_S`, `P5_RESET=1`.
Chaque inspection est copiée dans `report/sorties/p5_inspect_<heure>.txt`.

**Résultats de référence (12/12/2026) :**

| Moment | Lignes Silver | Dernier batch commité | Retard Kafka | Doublons |
|---|---:|---:|---|---:|
| Avant l'arrêt | 77 906 | 28 | ≈ 600 / partition | 0 |
| Après redémarrage puis plantage en plein batch | 107 900 | 40 | ≈ 1 700 / partition | 0 |
| Après rejeu du batch interrompu | 112 741 | 42 | **0** | **0** |

- 115 007 messages lus, 112 741 lignes Silver : l'écart (~2 %) correspond aux doublons du
  producteur et aux 6 événements de démonstration filtrés ;
- `DESCRIBE HISTORY` : une version `STREAMING UPDATE` (Append) par micro-batch, `epochId` = batch ;
- cohérence streaming / batch sur `trips_replay` : **15 612 = 15 612** trajets terminés et CA
  identique au centime dans les 4 villes (écart 0) ; Gold tumbling : 15 612 trajets.

### Partie 6 – GraphFrames puis GraphX

```bash
docker exec -it jupyter python notebooks/p6_graphframes.py
docker exec -it jupyter bash graphx/run_graphx.sh
```

GraphX relit les exports de GraphFrames (`gold/graph_export`) : lancer GraphFrames d'abord.
Variables de `p6_graphframes.py` : `P6_SOURCE` (Silver lu), `P6_MOTIF_MIN` (5),
`P6_CORRIDOR_MIN` (15), `P6_SEUIL_RATIO` (0,25), `P6_MAX_DIST_KM` (3), `P6_VIZ_CITY` (Marrakech).

**Résultats de référence (12/12/2026) :**
- graphe : **400 sommets, 10 354 arêtes** agrégées (12 800 par période) ; 28 trajets orphelins
  exclus, 377 boucles mises à part ; 0 arête inter-villes ; 4 composantes connexes (une par ville) ;
- scénarios retrouvés :
  - station qui se vide **S-CAS-074** : 108 départs, 0 arrivée (1re des 400) ;
  - boucle touristique **S-MAR-002 → S-MAR-004 → S-MAR-005** : 110 / 108 / 109 trajets (1re boucle) ;
  - flux pendulaires : centre d'affaires +4,2 vélos/jour le matin et −4,3 le soir, résidentiel l'inverse ;
  - véhicule défaillant **V-SC-0137** : 26 pannes (2 au plus pour les autres) ;
- PageRank : gares en tête (S-CAS-002, S-MAR-001, S-RAB-001) ;
- GraphX vs GraphFrames : **0 différence** sur les degrés, écart de PageRank ≤ 5·10⁻⁷,
  top 10 identique ; PageRank (20 itérations) 5,7 s en GraphX contre 15,2 s en GraphFrames ;
- premier couple de rééquilibrage : S-CAS-042 → S-CAS-074 (2,22 km, 5 vélos/jour, week-end).

Sorties : `report/sorties/p6_graphframes.txt`, `p6_graphx.txt`, `p6_timings.json` et
`report/captures/p6_graphe_marrakech.png`.

## Vérifier le lake

```bash
docker exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc ls --recursive local/lake/'
docker exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc du --depth 3 local/lake/'
```

## Compiler les rapports

Depuis `report/`, avec une distribution LaTeX **à jour**, ou sur Overleaf en important tout le
dossier `report/` :

```bash
pdflatex rapport_jalon2.tex && pdflatex rapport_jalon2.tex
```

## Dépannage

| Symptôme | Cause / solution |
|---|---|
| `ClassNotFoundException: S3AFileSystem` | script lancé avec `spark-submit` : relancer avec `python` |
| Chemins `/opt/...` réécrits sous Git Bash | préfixer par `MSYS_NO_PATHCONV=1`, ou utiliser PowerShell |
| Scripts `.py` / `.sh` en CRLF | `.gitattributes` force LF ; `git add --renormalize .` |
| http://localhost:4040 ne répond pas | la Spark UI n'existe que pendant l'exécution d'un script |
| Une application reste `WAITING`, `Stage 0: (0 + 0)` | une autre application occupe les 4 cœurs : l'arrêter (`docker exec jupyter sh -c "ps aux \| grep notebooks"` puis `kill <PID>`) |
| `Ctrl+C` laisse un script tourner en arrière-plan | avec `docker exec -i ... \| Tee-Object`, le signal n'atteint pas le conteneur : utiliser `-it`, ou vérifier avec `ps aux` et `kill` |
| Aucune sortie avec `\| Tee-Object` | Python tamponne sa sortie hors terminal : `python -u` |
| Accents illisibles dans PowerShell (`Gu├®liz`) | `[Console]::OutputEncoding = [System.Text.Encoding]::UTF8` |
| Gold Delta vide | aucune fenêtre fermée : laisser tourner, `--speed 10`, ou envoyer un poussoir (`inject_events.py push`) |
| Tout est écarté par le watermark après relance du producteur | le checkpoint a vu des `event_time` plus récents : relancer la P5 avec `P5_RESET=1` |
| `OutOfMemoryError: Java heap space` dans `connectedComponents` | corrigé dans `p6_graphframes.py` : `algorithm="graphx"`, AQE désactivé, driver 2 Go |
| Docker ne répond plus (`500 Internal Server Error`, commandes bloquées) | mémoire saturée : quitter Docker Desktop (ou `wsl --shutdown`, au besoin redémarrer le PC), puis `docker compose up -d` ; ne **jamais** utiliser `docker compose down -v` (supprime les volumes) |
| `pdflatex` : `Undefined control sequence \IfDocumentMetadataT` | MiKTeX partiellement à jour : `miktex packages update` |
| Accents remplacés par `?` dans spark-shell | utiliser `graphx/run_graphx.sh` (UTF-8 forcé) |
