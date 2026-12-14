# Soutenance Pedali.ma – Jalon 2

10 minutes de démonstration (pipeline streaming + analyse de graphes), puis questions
individuelles. Les deux membres du binôme doivent pouvoir répondre sur **toutes** les parties.

---

## 1. La veille (J-1)

- [ ] `git checkout main` puis `git pull origin main` sur le PC de démo ; `docker compose up -d --build` une fois.
- [ ] Docker Desktop : **Settings → Resources**, au moins 8 Go de mémoire si le réglage existe.
      Fermer Chrome/Teams/jeux pendant la démo.
- [ ] Faire **une répétition complète** chronométrée (section 3), deux fois.
- [ ] Vérifier que le lake contient déjà tout (Silver, Gold Delta, graph_analysis, graphx_results) :
      ```powershell
      docker exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc du --depth 2 local/lake/'
      ```
- [ ] Préparer le **plan B** : `report/rapport_jalon2.pdf` ouvert, captures dans `report/captures/`.
      Si Docker plante pendant la démo, on continue avec les captures sans s'arrêter.
- [ ] Se répartir la parole : par exemple A = intro + Partie 4 + Partie 6 (GraphFrames),
      B = Partie 5 + GraphX + bilan. Chacune connaît quand même tout.

## 2. Juste avant de passer (T-15 min)

Redémarrer le PC si Docker a déjà beaucoup tourné dans la journée. Puis, dans **4 terminaux**
ouverts dans `D:\Documents\pedali-bigdata` :

```powershell
# T0 - vérifications
docker compose up -d
docker compose ps -a                                    # tout running, kafka-init exited (0)
docker exec jupyter sh -c "ps aux | grep notebooks | grep -v grep"   # rien ne doit tourner
```

```powershell
# T1 - producteur temps réel (à laisser tourner)
docker exec -it jupyter python producer/producer.py --mode kafka --rate 20 --bootstrap kafka:9092 --stations data/stations.json
```

```powershell
# T2 - Partie 4, lancée 3 min avant de passer (30 min d'autonomie)
docker exec -it -e P4_RESET=1 -e P4_TIMEOUT_S=1800 jupyter python notebooks/p4_streaming.py
```

```powershell
# T3 - prêt à taper (NE PAS lancer avant le moment indiqué)
docker exec -it jupyter python producer/inject_events.py late --minutes 15 5
docker exec -it jupyter bash graphx/run_graphx.sh
```

Onglets du navigateur à ouvrir dans l'ordre :
1. http://localhost:8080 (Spark Master)
2. http://localhost:4040 (Spark UI de la P4, onglet **Structured Streaming**)
3. http://localhost:9001 (MinIO, bucket `lake`)
4. `report/rapport_jalon2.pdf` (figure d'architecture, page 2)
5. `report/captures/p6_graphe_marrakech.png`
6. Dans VS Code : `report/sorties/p5_inspect_152431.txt`, `p5_inspect_trips_replay_153714.txt`,
   `p6_graphframes.txt`

---

## 3. Déroulé minuté (10 min)

| Temps | Quoi montrer | Quoi dire (l'essentiel) |
|---|---|---|
| **0:00–1:00** | Figure d'architecture (rapport p. 2) | « Producteur → Kafka (3 partitions, clé trip_id) → Structured Streaming → MinIO Bronze/Silver/Gold → graphes. Cluster : 1 Master, 2 Workers de 2 cœurs. » |
| **1:00–1:45** | Spark Master :8080, puis MinIO :9001 | 2 Workers ALIVE ; l'application P4 tourne ; arborescence `bronze/ silver/ gold/ checkpoints/`. |
| **1:45–3:00** | T2 : console append, puis tableau complete ; :4040 Structured Streaming | « Table infinie : chaque message est une ligne. Micro-batch toutes les 10 s. Append = nouvelles lignes ; complete = toute la table (obligatoire sans watermark). » |
| **3:00–4:30** | **T3 : `inject_events.py late`** puis, au batch suivant dans T2 : comptage complete (2 lignes DEMO) et fenêtres (seulement 5MIN) | « Watermark = max(event_time) – 10 min. La fenêtre de l'événement à 15 min de retard est déjà close : il est écarté. Celui à 5 min entre. Le comptage sans watermark compte les deux. » |
| **4:30–4:45** | `Ctrl+C` dans T2 (arrêt propre), puis **lancer GraphX dans T3** (`run_graphx.sh`) | « GraphX tourne pendant que je présente la Partie 5. » |
| **4:45–7:00** | `p5_inspect_152431.txt` (Silver, doublons 0, offsets retard 0), `DESCRIBE HISTORY`, `p5_inspect_trips_replay_153714.txt` (cohérence) | « Dédoublonnage borné par le watermark, jointure stream-static, Silver Parquet city/date, Gold Delta. Arrêt de 20 min + plantage en plein batch : reprise au bon offset, 0 perte, 0 doublon. Streaming = batch : 15 612 trajets, écart 0. » |
| **7:00–8:30** | `p6_graphe_marrakech.png`, puis la fin de `p6_graphframes.txt` (scénarios) | « 400 sommets, 10 354 arêtes. `find()` retrouve la boucle S-MAR-002→004→005 ; S-CAS-074 se vide (108 départs, 0 arrivée) ; pendulaires matin/soir ; V-SC-0137 : 26 pannes. Rééquilibrage : S-CAS-042 → S-CAS-074, 2,2 km. » |
| **8:30–9:30** | T3 : sortie GraphX (comparaison + temps) | « Même graphe : 0 différence de degré, PageRank identique (GraphFrames appelle GraphX), GraphX 3 fois plus rapide mais pas de `find()`. » |
| **9:30–10:00** | Bilan | « Chaîne complète, reproductible, reprise vérifiée. Limites : petits fichiers Silver, watermark 10 min vs retards de 15 min, PageRank non pondéré. » |

**Si GraphX n'a pas fini à 8:30** : montrer `report/sorties/p6_graphx.txt` (même résultat).
**Si l'injection ne s'affiche pas** : montrer `report/captures/p4_watermark_fenetre.png`.
**Si Docker ne répond plus** : basculer sur le rapport PDF et les captures, sans s'excuser longuement.

---

## 4. Questions probables et réponses

### Partie 4 – Structured Streaming

**Q : Qu'est-ce que la « table infinie » ?**
Le flux Kafka est vu comme une table à laquelle chaque message ajoute une ligne. On écrit la
requête comme en batch ; Spark l'exécute de façon incrémentale, micro-batch après micro-batch,
en ne traitant que les nouvelles lignes et en conservant un état pour les agrégations.

**Q : Différence entre micro-batch et traitement continu ?**
Micro-batch : un petit job toutes les N secondes, latence ≈ trigger, toutes les opérations
possibles, exactly-once. Continu : tâches permanentes, latence de quelques ms, mais seulement
projections/filtres et garantie at-least-once. Nos agrégations et fenêtres exigent le micro-batch.

**Q : append, update, complete ?**
Append : uniquement les nouvelles lignes, une seule fois (avec agrégation, seulement si watermark :
fenêtre émise quand elle est close). Update : lignes modifiées par le batch. Complete : toute la
table à chaque batch, obligatoire pour une agrégation sans watermark ; l'état n'est jamais purgé.

**Q : Que devient un événement en retard de 15 minutes ?**
Il est écarté par l'agrégation fenêtrée : watermark = max(event_time) – 10 min, et la fin de sa
fenêtre est avant le watermark. Il est compté dans `numRowsDroppedByWatermark` (286 sur 20 min).
Il n'est pas perdu partout : il est dans Bronze et dans le comptage sans watermark.

**Q : Pourquoi `spark.sql.shuffle.partitions = 4` ?**
Par défaut 200 : chaque requête avec état créerait 200 tâches et 200 state stores par batch sur
4 cœurs. Avec 4, un batch de ~200 lignes prend 1 à 2 s.

**Q : À quoi sert le checkpoint ?**
Il contient `offsets/` (offsets prévus avant le batch), `commits/` (batch réussi), `state/` (état
des agrégations), `metadata`. Au redémarrage, la requête reprend au dernier batch commité avec son
état. Un checkpoint par requête, jamais partagé.

### Partie 5 – Pipeline de production

**Q : Pourquoi le watermark est-il nécessaire avec `dropDuplicates` ?**
Sans watermark, Spark garde toutes les clés vues pour toujours : l'état grossit sans fin. Avec la
colonne de watermark dans la clé, une clé plus ancienne que le watermark ne peut plus revenir, donc
elle est purgée. Contrepartie : un doublon plus en retard que le watermark n'est plus détecté.

**Q : Qu'est-ce qu'une jointure stream-static ?**
Le flux (trajets) est joint à chaque batch avec une table statique (400 stations), diffusée en
broadcast à chaque executor. Jointure left pour garder les stations inconnues (S-XXX-9xx).

**Q : tumbling, sliding, session ?**
Tumbling : fenêtres fixes sans recouvrement (10 min). Sliding : 10 min glissant toutes les 5 min,
chaque événement dans 2 fenêtres. Session : fenêtre par utilisateur qui se ferme après 5 min sans
événement ; elle regroupe les trajets enchaînés.

**Q : Pourquoi la table Gold restait vide au début ?**
En mode append, une fenêtre n'est écrite qu'une fois close (watermark > fin de fenêtre). Il faut
que le temps d'événement avance : producteur `--speed 10`, ou un événement « poussoir ».

**Q : Comment garantissez-vous l'exactly-once ?**
Source rejouable (Kafka relit à partir d'un offset) + checkpoint (offsets écrits avant, commit
après ; un batch non commité est rejoué avec les mêmes offsets) + sink idempotent (Parquet :
`_spark_metadata` ; Delta : transaction par `(queryId, epochId)`). Preuve : 0 doublon de
`(partition, offset)` après un arrêt et un plantage.

**Q : Pourquoi la console n'est-elle pas exactly-once ?**
Pas de journal ni de transaction : un batch rejoué est réaffiché, et rien n'est conservé.
Au mieux at-least-once, pour le débogage seulement.

**Q : Pourquoi `kafka-consumer-groups --describe` ne montre-t-il pas les offsets de Spark ?**
Structured Streaming ne committe pas ses offsets dans Kafka ; la source de vérité est le
checkpoint. Nos groupes `pedali-p5-...` n'ont pas d'offset. Pour l'illustrer, le script recopie les
offsets du checkpoint dans un groupe miroir `pedali-p5-checkpoint` : CURRENT-OFFSET = checkpoint.

**Q : Comment prouvez-vous « sans perte » ?**
Après redémarrage, retard Kafka = 0 (checkpoint = end offsets), messages publiés pendant l'arrêt
présents dans Silver, et 115 007 messages lus pour 112 741 lignes : l'écart de 2 % correspond
aux doublons du producteur. Et sur l'historique rejoué : 15 612 = 15 612.

**Q : Pourquoi aucun événement écarté lors du rejeu, alors que 286 en P4 ?**
En rejeu, un batch de 5 000 messages couvre des heures de temps simulé : un retardataire arrive
dans le même batch que ses voisins, avant que le watermark avance. En temps réel, un batch couvre
10 s : un retard de plus de 10 min passe sous le watermark.

**Q : Pourquoi Delta Lake plutôt que Parquet pour Gold ?**
Transactions ACID (journal `_delta_log`), écritures idempotentes par epochId, historique et
time travel (`DESCRIBE HISTORY`), possibilité de `MERGE`/`OPTIMIZE`.

### Partie 6 – Graphes

**Q : Modèle du graphe ?**
Sommets = 400 stations (id, ville, type de zone, capacité, coordonnées). Arêtes orientées =
trajets ENDED agrégés par (départ, arrivée) : nombre de trajets, durée et distance moyennes ;
variante par période. Orphelins exclus (28), boucles mises à part (377).

**Q : Pourquoi 0 arête inter-villes et 4 composantes ?**
Un trajet commence et finit dans la même ville : les 4 réseaux sont disjoints, et chacun est
connexe.

**Q : Comment fonctionne `find()` ?**
Motif déclaratif `(a)-[e1]->(b); (b)-[e2]->(a)` traduit en jointures de DataFrames. On filtre
`a.id < b.id` pour ne garder chaque paire/cycle qu'une fois, et on limite aux arêtes ≥ 5 trajets
pour éviter l'explosion combinatoire.

**Q : Que mesure PageRank ici, et ses limites ?**
L'attractivité structurelle : une station reçoit des trajets de nombreuses stations bien reliées
(gares, centres d'affaires). Limites : ici non pondéré par le nombre de trajets, ignore l'heure et
la capacité ; la boucle touristique, très fréquentée, n'est pas dans le top 10.

**Q : Comment passez-vous de `station_id` (String) au VertexId (Long) ?**
Tri des identifiants puis `zipWithIndex` : identifiants denses, stables tant que le référentiel ne
change pas, sans collision (contrairement à un hash). La table de correspondance est écrite.

**Q : Pourquoi GraphFrames et GraphX donnent-ils exactement le même PageRank ?**
`GraphFrame.pageRank` appelle l'implémentation de GraphX, avec les mêmes paramètres
(20 itérations, reset 0,15). La différence est l'API (DataFrames/PySpark vs RDD/Scala) et le coût
de conversion, d'où GraphX ~3 fois plus rapide (5,7 s vs 15,2 s).

**Q : Quel problème avez-vous eu avec GraphFrames ?**
`connectedComponents` (algorithme par défaut) : OutOfMemoryError dans le driver. AQE régénérait
le texte du plan à chaque itération, et ce plan grossit. Solution : `algorithm="graphx"`,
AQE désactivé, driver à 2 Go.

**Q : Que calcule ShortestPaths ?**
Pour chaque station, le nombre minimal d'arêtes à suivre (dans le sens des trajets) pour atteindre
la gare de sa ville. Toutes y arrivent en 2 sauts au plus. Non pondéré.

**Q : Règle de rééquilibrage ?**
Solde net par jour et par période / capacité ; ≤ –0,25 : à réapprovisionner ; ≥ +0,25 : à délester.
Priorité = |ratio| × (1 + PageRank relatif). Couple camion : station qui sature la plus proche
(haversine, même ville et période). Exemple : S-CAS-042 → S-CAS-074, 2,22 km, 5 vélos/jour.

### Parties 1 à 3 (rappel, peut tomber en question individuelle)

**Q : Driver, Executor, Cluster Manager ?**
Driver (conteneur jupyter) : construit le DAG, découpe en stages et tâches. Cluster Manager
(Master standalone) : alloue les ressources. Executors (1 par Worker, 2 cœurs) : exécutent les
tâches, gardent le cache, écrivent le shuffle.

**Q : Transformation ou action ?**
Transformations paresseuses (`map`, `filter`, `reduceByKey`) : construisent le lineage. Actions
(`count`, `collect`) : déclenchent un job.

**Q : Pourquoi `when/otherwise` plutôt qu'une UDF ?**
L'UDF Python sort de la JVM ligne par ligne (sérialisation) et est opaque pour Catalyst.
L'expression native est optimisée et compilée : 1,77 s contre 19,7 s chez nous.

**Q : BroadcastHashJoin ou SortMergeJoin ?**
Stations (84 Ko) sous le seuil de broadcast (10 Mo) : envoyées à chaque executor, pas de shuffle
de jointure.

### Questions transverses

**Q : Pourquoi lancer avec `python` et pas `spark-submit` ?**
Les jars sont dans `spark.jars.packages` du builder ; ce réglage n'est appliqué que si PySpark
démarre lui-même la JVM. Avec spark-submit, S3A est introuvable.

**Q : Principales difficultés ?**
Ressources (4 cœurs, saturation mémoire de Docker), arrêt propre des requêtes sur Ctrl+C,
OOM de GraphFrames, format JSONL des stations, compatibilité des versions (Spark 3.5.3 / Scala
2.12 / Delta 3.2.1 / GraphFrames 0.8.4).

**Q : Améliorations possibles ?**
Compacter Silver (Delta + OPTIMIZE), watermark de 15 min, PageRank pondéré, plus courts chemins
par durée, optimisation des tournées de camions, tableau de bord sur les tables Gold.
