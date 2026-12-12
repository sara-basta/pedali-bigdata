# Guide d'exécution – Jalon 2 (Parties 4, 5, 6)

Toutes les commandes se lancent depuis le dossier du projet, dans **PowerShell**.
Sous Git Bash, les commandes ci-dessous marchent aussi (chemins relatifs) ; seules celles qui
contiennent `/opt/...` demandent le préfixe `MSYS_NO_PATHCONV=1`.

Convention : **T1**, **T2**, **T3** = trois terminaux ouverts en même temps.
Après chaque étape, gardez les sorties : les scripts en écrivent déjà une partie dans
`report/sorties/` ; le reste se copie depuis le terminal.

---

## Étape 1 – Environnement, données officielles, producteur

### 1.1 Reconstruire et démarrer

L'image change (ajout de `matplotlib` pour la visualisation de la Partie 6) : `--build` est nécessaire.

```powershell
docker compose up -d --build
docker compose ps -a
```

Attendu : `kafka`, `minio`, `minio-console`, `spark-master`, `spark-worker-1`, `spark-worker-2`,
`jupyter` en `running` ; `kafka-init` en `exited (0)`.

```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic trips
docker exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc ls local/'
```

Attendu : `PartitionCount: 3` et le bucket `lake/`.

### 1.2 Données : on passe au `producer.py` officiel

Le jalon 1 utilisait les générateurs de secours (`gen_fake_*`). Le jalon 2 utilise le
`producer.py` et le `stations.json` fournis par l'enseignant (copiés dans `producer/` et `data/`) :
ils contiennent les scénarios que la Partie 6 doit retrouver (station qui se vide, boucle
touristique, pendulaires, véhicule défaillant).

```powershell
docker exec -it jupyter python producer/producer.py --mode file --n 50000 --stations data/stations.json --output data/trips_history.jsonl
docker exec -it jupyter python producer/upload_to_minio.py
docker exec -it jupyter python producer/upload_to_minio.py data/stations.json lake/bronze/ref/stations.json
```

Les chiffres de référence changent : relancer les Parties 2 et 3 (la Partie 3 réécrit la couche
Silver `trips_history`, qui sert de source à la Partie 6).

```powershell
docker exec -it jupyter python notebooks/p1_cluster.py
docker exec -it jupyter python notebooks/p2_rdd.py
docker exec -it jupyter python notebooks/p3_dataframes.py
```

> Contrôle indicatif : le générateur est déterministe (graine 42). Lors de mon test local du
> même `producer.py`, le fichier faisait 50 000 lignes et 15 612 trajets ENDED distincts, et
> `p3` lisait 400 stations. Ce sont MES chiffres de test : notez les vôtres pour le rapport.

`p3_dataframes.py` a été corrigé : le `stations.json` officiel est en JSONL (un objet par
ligne). L'ancienne lecture `multiLine` n'en lisait qu'**une** station.

### 1.3 Producteur temps réel

T1 :

```powershell
docker exec -it jupyter python producer/producer.py --mode kafka --rate 20 --bootstrap kafka:9092 --stations data/stations.json
```

Le producteur simule d'abord une heure de « préchauffage » (quelques secondes), puis affiche
un compteur toutes les 10 s. `Ctrl+C` l'arrête proprement (flush).

T2 : vérifier que le flux arrive (clé = `trip_id`) :

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic trips --max-messages 5 --property print.key=true --property print.partition=true
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic trips
```

**Captures :** `docker compose ps`, topic `--describe`, consumer console, Spark Master (2 workers).

---

## Étape 2 – Partie 4 : Structured Streaming

T1 : producteur **en temps réel** (`--speed 1`, valeur par défaut), comme en 1.3.

T2 :

```powershell
docker exec -it -e P4_RESET=1 jupyter python notebooks/p4_streaming.py
```

4 requêtes tournent ensemble : console brute (append), Bronze JSON (`lake/bronze/trips_raw/`),
comptage ville × statut (complete), fenêtre de 2 min avec watermark de 10 min (update).
Toutes les 30 s : `status` et `lastProgress` de chaque requête. Arrêt automatique après 300 s
(`P4_TIMEOUT_S`) ou `Ctrl+C`.

T3, après 2 ou 3 micro-batches (démonstration du watermark) :

```powershell
docker exec -it jupyter python producer/inject_events.py late --minutes 15 5
```

Ce qu'il faut voir :
- sink console brut : les deux lignes `DEMO_RETARD_15MIN` et `DEMO_RETARD_5MIN` ;
- comptage ville × statut (complete, **sans** watermark) : les deux villes DEMO apparaissent ;
- requête fenêtrée (watermark) : seule `DEMO_RETARD_5MIN` apparaît ; une ligne
  `>>> p4_watermark_window batch N : 1 ligne(s) écartée(s) car plus ancienne(s) que le watermark ...` ;
- en fin d'exécution : `Lignes écartées par le watermark (cumul)` (inclut aussi les retards
  naturels du producteur, jusqu'à 15 min).

Comparer les modes (relancer avec un mode à chaque fois) :

```powershell
docker exec -it -e P4_WM_MODE=append jupyter python notebooks/p4_streaming.py
docker exec -it -e P4_WM_MODE=complete jupyter python notebooks/p4_streaming.py
```

En `append`, une fenêtre n'est affichée qu'une fois, quand le watermark dépasse sa fin
(≈ 12 min en temps d'événement). En `complete`, rien n'est écarté (`numRowsDroppedByWatermark = 0`)
et l'état n'est jamais purgé.

Bronze dans MinIO :

```powershell
docker exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc ls --recursive local/lake/bronze/trips_raw/ | tail -5 && mc ls --recursive local/lake/checkpoints/p4_bronze_raw/'
```

**Sorties :** `report/sorties/p4_progress.jsonl` (un `lastProgress` JSON par batch, écrit par le script).
Copier aussi la sortie console dans `report/sorties/p4_console.txt`.

**Captures :** console avec 3 micro-batches successifs (`p4_console_batches.png`), table complete
(`p4_counts_complete.png`), démonstration du watermark (`p4_watermark.png`), Spark UI
http://localhost:4040 onglet *Structured Streaming* (`p4_ui_streaming.png`), DAG d'un
micro-batch (`p4_dag_microbatch.png`), MinIO `bronze/trips_raw` (`p4_minio_bronze.png`).

---

## Étape 3 – Partie 5 : pipeline Silver / Gold (Delta)

### 3.1 Flux temps réel, arrêt / redémarrage

T1 : arrêter le producteur de l'étape 2 (`Ctrl+C`), puis le relancer **accéléré** (le temps
simulé avance 10 fois plus vite : une fenêtre de 10 min se ferme en ~2 min réelles).
**Ne plus l'arrêter pendant toute l'étape 3.1** (un nouveau lancement repartirait à l'heure
actuelle, donc derrière le watermark).

```powershell
docker exec -it jupyter python producer/producer.py --mode kafka --rate 20 --speed 10 --bootstrap kafka:9092 --stations data/stations.json
```

T2, premier lancement (repart de zéro, lit le topic depuis `earliest`) :

```powershell
docker exec -it -e P5_RESET=1 jupyter python notebooks/p5_pipeline.py
```

Après ~5 min (des lignes `p5_gold_tumbling ... entrée=` > 0 et un état qui se purge),
faire `Ctrl+C` : le script arrête les requêtes puis lance l'**inspection** (Silver, Gold Delta,
`DESCRIBE HISTORY`, offsets). Sa sortie est copiée dans `report/sorties/p5_inspect_<heure>.txt`
(c'est l'état « AVANT »).

Attendre **2 minutes** (le producteur continue), puis relancer **sans** `P5_RESET` :

```powershell
docker exec -it jupyter python notebooks/p5_pipeline.py
```

Au démarrage : `reprise silver : dernier batch commité N, offsets {...}`. Laisser tourner
2 à 3 min puis `Ctrl+C` → inspection « APRÈS ».

Preuves à comparer dans les deux fichiers `p5_inspect_*.txt` :
- `doublons (partition, offset Kafka) : 0` et `doublons (trip_id, status, event_ts) : 0` ;
- le tableau « Messages par minute d'ingestion Kafka » : les minutes pendant lesquelles le
  pipeline était arrêté sont présentes (messages lus au redémarrage, rien de perdu) ;
- les offsets du checkpoint ≈ end offsets Kafka (retard faible) ;
- le nombre de lignes Silver a augmenté ; `DESCRIBE HISTORY` montre de nouvelles versions
  `STREAMING UPDATE` avec un `epochId` qui continue.

Checkpoint et offsets dans MinIO :

```powershell
docker exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc ls local/lake/checkpoints/p5/silver/offsets/ | tail -3 && mc ls local/lake/checkpoints/p5/silver/commits/ | tail -3'
```

Puis afficher le dernier fichier (remplacer 12 par le dernier numéro listé) :

```powershell
docker exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc cat local/lake/checkpoints/p5/silver/offsets/12'
```

Consumer groups Kafka :

```powershell
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group pedali-p5-checkpoint
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic trips
```

Ce qu'on voit réellement : les groupes `pedali-p5-...` créés par Spark n'ont **pas d'offset
committé** (CURRENT-OFFSET `-`) : Structured Streaming ne committe pas dans Kafka, la source
de vérité est le checkpoint. Le groupe `pedali-p5-checkpoint` est un « miroir » : l'inspection
y recopie les offsets du checkpoint Silver, pour que `--describe` affiche CURRENT-OFFSET = checkpoint
et le LAG par rapport à LOG-END-OFFSET.

### 3.2 Cohérence sur l'historique complet (topic dédié)

T1 : arrêter le producteur (`Ctrl+C`). Puis :

```powershell
docker exec -it jupyter python producer/replay_history.py
docker exec -it -e P5_TOPIC=trips_replay -e P5_RESET=1 jupyter python notebooks/p5_pipeline.py
```

Quand toutes les requêtes affichent `entrée=0 lignes` (tout est lu), en T3 :

```powershell
docker exec -it jupyter python producer/inject_events.py push --at 2026-11-16T12:00:00Z --topic trips_replay
```

Ce poussoir (event_time après la fin de l'historique) fait avancer le watermark et ferme les
dernières fenêtres. Attendre 2 batches, puis `Ctrl+C`. L'inspection affiche le tableau
`[Cohérence]` : trajets ENDED et CA par ville en batch (relu dans `lake/bronze/history`) et
en streaming (Silver), avec l'écart. Expérience complémentaire :

```powershell
docker exec -it -e P5_TOPIC=trips_replay -e P5_RESET=1 -e P5_WATERMARK="15 minutes" jupyter python notebooks/p5_pipeline.py
```

**Captures :** Spark UI *Structured Streaming* avec les 4 requêtes (`p5_ui_streaming.png`), inspection
Silver (`p5_silver.png`), Gold + `DESCRIBE HISTORY` (`p5_delta_history.png`), redémarrage
(`p5_reprise.png`), `kafka-consumer-groups --describe` (`p5_consumer_groups.png`), fichier offsets
du checkpoint (`p5_checkpoint_offsets.png`), cohérence replay (`p5_coherence.png`).

---

## Étape 4 – Partie 6 : GraphFrames (PySpark)

```powershell
docker exec -it jupyter python notebooks/p6_graphframes.py
```

Source par défaut : `lake/silver/trips_history` (Partie 3, 7 jours d'historique). Variante :
`-e P6_SOURCE=s3a://lake/silver/trips_clean_trips_replay` (Silver de la Partie 5).

Le premier lancement télécharge le jar GraphFrames (Internet). Le module Python `graphframes`
est contenu dans ce jar : rien à installer avec pip.

Sorties : contrôles par ville, motifs (allers-retours, boucles de 3 stations, corridors), degrés,
soldes nets par période, PageRank, composantes, stations à rééquilibrer, couples camion,
vérification des 4 scénarios, exports `lake/gold/graph_analysis/result_type=*/city=*`,
`lake/gold/graph_export/` (pour GraphX), `report/sorties/p6_timings.json`, image
`report/captures/p6_graphe_marrakech.png`.

Copier la sortie console dans `report/sorties/p6_graphframes.txt`.

**Captures :** boucle de 3 stations / aller-retour (`p6_motifs.png`), solde par zone et période
(`p6_pendulaires.png`), liste de rééquilibrage (`p6_reequilibrage.png`), scénarios (`p6_scenarios.png`),
MinIO `gold/graph_analysis` (`p6_minio_gold.png`).

## Étape 5 – Partie 6 : GraphX (Scala)

```powershell
docker exec -it jupyter bash graphx/run_graphx.sh
```

Le script relit `lake/gold/graph_export`, calcule degrés, PageRank (statique 20 itérations et
dynamique avec tolérance), composantes connexes, plus courts chemins vers les 4 gares, écrit
`lake/gold/graphx_results/` puis compare avec GraphFrames (degrés, PageRank, temps) et rend la main.

Copier la sortie dans `report/sorties/p6_graphx.txt`.

**Captures :** top 10 PageRank GraphX (`p6_graphx_pagerank.png`), comparaison
(`p6_comparaison.png`), Spark UI des jobs GraphX (`p6_graphx_ui.png`).

## Étape 6 – Vue finale du lake

Liste complète (preuve demandée par l'énoncé) enregistrée en UTF-8, puis résumé par dossier :

```powershell
docker exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc ls --recursive local/lake/' | Out-File -Encoding utf8 report/sorties/mc_ls_lake_jalon2.txt
docker exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc du --depth 3 local/lake/'
```

**Capture :** `mc du` + un extrait de la liste montrant Bronze, Silver, Gold (`p6_minio_lake_final.png`).

---

## Dépannage

| Symptôme | Cause / solution |
|---|---|
| `ClassNotFoundException: S3AFileSystem` | script lancé avec `spark-submit` : lancer avec `python` |
| Une requête reste `Waiting for next trigger` avec `entrée=0` | producteur arrêté, ou `startingOffsets=latest` sur un topic sans nouveaux messages |
| Gold `0 ligne` | aucune fenêtre fermée : attendre, `--speed 10`, ou envoyer un poussoir |
| Tout est écarté par le watermark après relance du producteur | un checkpoint a vu des event_time plus récents : relancer avec `P5_RESET=1` |
| Une 2e application Spark reste `WAITING` | les 4 cœurs sont pris (`spark.cores.max=4`) : arrêter l'autre script |
| `No module named graphframes` | le script ajoute le jar avec `addPyFile` ; vérifier que le jar a bien été téléchargé (Internet) |
| `Checkpoint directory has not been set` | `sc.setCheckpointDir` manquant (déjà fait dans p6) |
| Accents remplacés par `?` dans spark-shell | utiliser `graphx/run_graphx.sh` (UTF-8 forcé) |
