"""Partie 4 - Structured Streaming depuis Kafka.

Prérequis (terminal 1) : le producteur tourne et publie dans le topic trips
    docker exec -it jupyter python producer/producer.py --mode kafka --rate 20 --bootstrap kafka:9092 --stations data/stations.json

Lancement (terminal 2) :
    docker exec -it jupyter python notebooks/p4_streaming.py

Démonstration du watermark (terminal 3, après 2 ou 3 micro-batches) :
    docker exec -it jupyter python producer/inject_events.py late --minutes 15 5

Variables d'environnement (toutes facultatives) :
    P4_STARTING_OFFSETS  latest (défaut) | earliest   - utilisé seulement au 1er démarrage d'un checkpoint
    P4_MAX_OFFSETS       nb max de messages lus par micro-batch (défaut 2000)
    P4_TRIGGER           intervalle des micro-batches (défaut "10 seconds")
    P4_TIMEOUT_S         durée de la démonstration avant arrêt propre (défaut 300 s)
    P4_MONITOR_S         intervalle d'affichage de status / lastProgress (défaut 30 s)
    P4_WM_MODE           mode de sortie de la requête fenêtrée : update (défaut) | append | complete
    P4_WINDOW            durée des fenêtres de la requête avec watermark (défaut "2 minutes")
    P4_RESET             1 = supprime les checkpoints de la Partie 4 avant de démarrer
"""
import json
import os
import signal
import time

from pyspark.sql import functions as F

from pedali_common import (BRONZE, CHECKPOINTS, KAFKA_BOOTSTRAP, PKG_KAFKA, TOPIC, TRIP_SCHEMA,
                           delete_path, get_spark)

STARTING_OFFSETS = os.getenv("P4_STARTING_OFFSETS", "latest")
MAX_OFFSETS = int(os.getenv("P4_MAX_OFFSETS", "2000"))
TRIGGER = os.getenv("P4_TRIGGER", "10 seconds")
TIMEOUT_S = int(os.getenv("P4_TIMEOUT_S", "300"))
MONITOR_S = int(os.getenv("P4_MONITOR_S", "30"))
WM_MODE = os.getenv("P4_WM_MODE", "update")
WINDOW = os.getenv("P4_WINDOW", "2 minutes")
RESET = os.getenv("P4_RESET", "0") == "1"

BRONZE_RAW = f"{BRONZE}/trips_raw"
# Un checkpoint DÉDIÉ par requête : deux requêtes ne doivent jamais partager un checkpoint
CKPT = {
    "bronze": f"{CHECKPOINTS}/p4_bronze_raw",
    "counts": f"{CHECKPOINTS}/p4_counts_city_status",
    "watermark": f"{CHECKPOINTS}/p4_watermark_window",
}
PROGRESS_LOG = os.getenv("P4_PROGRESS_LOG", "/opt/pedali/report/sorties/p4_progress.jsonl")

# Ressources : 4 cœurs en tout (2 Workers x 2). Les 4 requêtes partagent les mêmes
# executors ; chaque micro-batch lance 3 tâches de lecture (1 par partition Kafka) et, pour
# les requêtes avec état, spark.sql.shuffle.partitions tâches (200 par défaut = 200 petites
# tâches et 200 state stores par requête : beaucoup trop pour 4 cœurs). On le réduit à 4.
SPARK_CONF = {
    "spark.sql.shuffle.partitions": "4",
    "spark.cores.max": "4",                       # toute l'application tient sur le cluster
    "spark.sql.session.timeZone": "UTC",          # event_time est en UTC (suffixe Z)
    "spark.sql.streaming.metricsEnabled": "true",
}


# ---------------------------------------------------------------- 1. Source Kafka
def read_kafka(spark, topic=TOPIC, starting_offsets=STARTING_OFFSETS, max_offsets=MAX_OFFSETS):
    """Table « infinie » alimentée par le topic Kafka.

    Colonnes fournies par la source Kafka :
      key        binary  clé du message (ici trip_id : même trajet -> même partition)
      value      binary  contenu du message (l'événement JSON en UTF-8)
      topic      string  nom du topic (trips)
      partition  int     numéro de partition (0, 1, 2)
      offset     long    position du message dans sa partition (croissante, sans trou)
      timestamp  timestamp  date d'écriture dans Kafka (temps d'ingestion, PAS event_time)
      timestampType int  0 = CreateTime (horodatage du producteur)
    """
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", topic)
            .option("startingOffsets", starting_offsets)   # ignoré si le checkpoint existe
            .option("maxOffsetsPerTrigger", max_offsets)   # borne le débit d'un micro-batch
            .option("failOnDataLoss", "false")
            .load())


# ---------------------------------------------------------------- 2. from_json + event_ts
def parse_trips(kafka_df):
    """value (binaire) -> colonnes typées avec TRIP_SCHEMA (Partie 3), + event_ts (timestamp)."""
    return (kafka_df
            .select(F.col("partition").alias("kafka_partition"),
                    F.col("offset").alias("kafka_offset"),
                    F.col("timestamp").alias("kafka_ts"),
                    F.from_json(F.col("value").cast("string"), TRIP_SCHEMA).alias("t"))
            .select("t.*", "kafka_partition", "kafka_offset", "kafka_ts")
            .withColumn("event_ts", F.to_timestamp("event_time")))


def build_queries(spark, kafka_df):
    """Construit et démarre les 4 requêtes de la Partie 4 sur une seule SparkSession."""
    trips = parse_trips(kafka_df)
    queries = []

    # ------------------------------------------------------------ 3. Sink console (append)
    # Sans agrégation : chaque micro-batch affiche uniquement les NOUVELLES lignes.
    q_console = (trips.select("event_time", "trip_id", "city", "status", "vehicle_type",
                              "start_station", "end_station", "price_mad",
                              "kafka_partition", "kafka_offset")
                 .writeStream.queryName("p4_console_brut")
                 .format("console").outputMode("append")
                 .option("truncate", False).option("numRows", 10)
                 .trigger(processingTime=TRIGGER)
                 .start())
    queries.append(q_console)
    # Pas de checkpointLocation pour la console : Spark utilise un dossier temporaire.
    # C'est voulu : la console n'est pas un sink fiable (voir rapport, exactly-once).

    # ------------------------------------------------------------ 4. Bronze : JSON brut
    # On garde le message tel que lu dans Kafka (value en texte, non parsé) + ses
    # métadonnées : la couche Bronze doit permettre de tout rejouer.
    raw = kafka_df.select(F.col("key").cast("string").alias("key"),
                          F.col("value").cast("string").alias("value"),
                          "topic", "partition", "offset",
                          F.col("timestamp").alias("kafka_ts"))
    q_bronze = (raw.writeStream.queryName("p4_bronze_trips_raw")
                .format("json").outputMode("append")
                .option("path", BRONZE_RAW)
                .option("checkpointLocation", CKPT["bronze"])
                .trigger(processingTime="30 seconds")      # moins de petits fichiers dans MinIO
                .start())
    queries.append(q_bronze)

    # ------------------------------------------------------------ 5. Comptage ville x statut
    # Agrégation SANS watermark : mode complete obligatoire (append refusé : Spark ne sait
    # jamais quand un groupe est « fini »). Toute la table de résultat est réaffichée à
    # chaque batch et l'état grossit sans limite (acceptable ici : 4 villes x 5 statuts).
    counts = (trips.groupBy("city", "status").count()
              .orderBy("city", "status"))
    q_counts = (counts.writeStream.queryName("p4_counts_city_status")
                .format("console").outputMode("complete")
                .option("truncate", False).option("numRows", 50)
                .option("checkpointLocation", CKPT["counts"])
                .trigger(processingTime=TRIGGER)
                .start())
    queries.append(q_counts)

    # ------------------------------------------------------------ 6. Watermark 10 min + fenêtre
    # watermark = max(event_ts vu dans les batches précédents) - 10 min, recalculé à la fin
    # de chaque batch. Pour une agrégation fenêtrée, Spark compare la FIN de la fenêtre au
    # watermark : si fin <= watermark, la fenêtre est close, la ligne retardataire est
    # écartée (compteur numRowsDroppedByWatermark dans lastProgress.stateOperators) et l'état
    # de la fenêtre est purgé. Fenêtres tumbling courtes (2 min) : un événement en retard de
    # 15 min tombe dans une fenêtre finie depuis au moins 13 min (< watermark, donc écarté),
    # un événement en retard de 5 min dans une fenêtre encore ouverte (pris en compte).
    windowed = (trips.withWatermark("event_ts", "10 minutes")
                .groupBy(F.window("event_ts", WINDOW).alias("w"), "city")
                .agg(F.count("*").alias("nb_events"),
                     F.sum(F.when(F.col("status") == "ENDED", 1).otherwise(0)).alias("nb_ended"),
                     F.max("event_ts").alias("max_event_ts"))
                .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                        "city", "nb_events", "nb_ended", "max_event_ts"))
    # update   : seules les fenêtres modifiées dans le batch sont affichées (immédiat)
    # append   : une fenêtre n'est affichée qu'UNE fois, quand le watermark dépasse sa fin
    #            (ici au plus tôt 2 + 10 = 12 min, en temps d'événement, après son début)
    # complete : autorisé, mais tout l'état est conservé : le watermark ne purge plus rien
    #            (en complete, Spark ignore aussi le watermark pour écarter les retardataires)
    if WM_MODE == "complete":
        windowed = windowed.orderBy("window_start", "city")
    q_wm = (windowed.writeStream.queryName("p4_watermark_window")
            .format("console").outputMode(WM_MODE)
            .option("truncate", False).option("numRows", 40)
            .option("checkpointLocation", CKPT["watermark"] + f"_{WM_MODE}")
            .trigger(processingTime=TRIGGER)
            .start())
    queries.append(q_wm)
    return queries


# ---------------------------------------------------------------- 7. Suivi et arrêt propre
def progress_summary(q):
    """Résumé lisible de query.status et query.lastProgress."""
    p = q.lastProgress
    st = q.status
    if not p:
        return f"[{q.name}] {st['message']} (aucun batch terminé)"
    ops = p.get("stateOperators") or []
    state = ""
    if ops:
        state = (f" | état={sum(o.get('numRowsTotal', 0) for o in ops)} lignes"
                 f", écartées par watermark={sum(o.get('numRowsDroppedByWatermark', 0) for o in ops)}")
    wm = p.get("eventTime", {}).get("watermark")
    return (f"[{q.name}] batch={p['batchId']} entrée={p['numInputRows']} lignes"
            f" ({p.get('inputRowsPerSecond', 0):.1f}/s in, {p.get('processedRowsPerSecond', 0):.1f}/s traitées)"
            f" durée={p['durationMs'].get('triggerExecution', 0)} ms"
            + (f" | watermark={wm}" if wm else "") + state
            + f" | {st['message']}")


def monitor(spark, queries, timeout_s=TIMEOUT_S, every_s=MONITOR_S, log_path=PROGRESS_LOG):
    """Affiche périodiquement l'état des requêtes, enregistre les progress, puis arrête tout.

    Ctrl+C : PySpark installe par défaut un gestionnaire SIGINT qui appelle cancelAllJobs()
    PENDANT l'appel Java bloquant awaitAnyTermination ; ce double appel py4j fait planter
    le script (« reentrant call »). On remplace donc ce gestionnaire par un simple drapeau,
    lu entre deux attentes courtes (POLL_S) : l'arrêt reste propre (q.stop()).
    """
    poll_s = 5
    stop = {"flag": False}
    previous = signal.getsignal(signal.SIGINT)

    def on_sigint(*_):
        if not stop["flag"]:
            print("\nCtrl+C reçu : arrêt propre des requêtes au prochain point de contrôle...")
        stop["flag"] = True

    signal.signal(signal.SIGINT, on_sigint)
    deadline = time.time() + timeout_s
    next_report = time.time() + every_s
    seen = {}
    dropped = {q.name: 0 for q in queries}     # lignes écartées par le watermark (cumul)
    log = None
    try:
        os.makedirs(os.path.dirname(log_path), exist_ok=True)
        log = open(log_path, "a", encoding="utf-8")
    except OSError:
        pass
    try:
        while time.time() < deadline and not stop["flag"]:
            # Lève une exception si une requête a échoué ; sinon rend la main après poll_s
            spark.streams.awaitAnyTermination(poll_s)
            spark.streams.resetTerminated()
            if not any(q.isActive for q in queries):
                break
            if time.time() < next_report or stop["flag"]:
                continue
            next_report = time.time() + every_s
            print("\n" + "-" * 30 + f" suivi {time.strftime('%H:%M:%S')} " + "-" * 30)
            for q in queries:
                print(progress_summary(q))
                for p in q.recentProgress:      # journal complet (une ligne JSON par batch)
                    k = (q.name, p["batchId"])
                    if k in seen:
                        continue
                    seen[k] = True
                    n = sum(o.get("numRowsDroppedByWatermark", 0) for o in p.get("stateOperators") or [])
                    if n:
                        dropped[q.name] += n
                        print(f"  >>> {q.name} batch {p['batchId']} : {n} ligne(s) écartée(s) car plus "
                              f"ancienne(s) que le watermark {p.get('eventTime', {}).get('watermark')}")
                    if log:
                        log.write(json.dumps({"query": q.name, **p}) + "\n")
            if log:
                log.flush()
    finally:
        for q in queries:
            if q.isActive:
                q.stop()                        # termine proprement le batch en cours
        signal.signal(signal.SIGINT, previous)
        if log:
            log.close()
    print("Toutes les requêtes sont arrêtées.")
    print("Lignes écartées par le watermark (cumul) :", dropped)


def main():
    spark = get_spark("pedali-p4-streaming", [PKG_KAFKA], conf=SPARK_CONF)
    spark.sparkContext.setLogLevel("WARN")
    if RESET:
        print("P4_RESET=1 : suppression des checkpoints de la Partie 4")
        for path in CKPT.values():
            for suffix in ("", "_update", "_append", "_complete"):
                delete_path(spark, path + suffix)

    print("=" * 70)
    print(f"Kafka {KAFKA_BOOTSTRAP} / topic {TOPIC} | startingOffsets={STARTING_OFFSETS}"
          f" | maxOffsetsPerTrigger={MAX_OFFSETS} | trigger={TRIGGER}")
    print(f"Fenêtre watermark : {WINDOW}, mode {WM_MODE} | arrêt automatique dans {TIMEOUT_S} s")
    print(f"Bronze : {BRONZE_RAW}")
    print("=" * 70)

    kafka_df = read_kafka(spark)
    kafka_df.printSchema()            # key, value, topic, partition, offset, timestamp, timestampType
    queries = build_queries(spark, kafka_df)
    monitor(spark, queries)
    spark.stop()


if __name__ == "__main__":
    main()