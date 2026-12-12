"""Partie 5 - Pipeline de production Spark-Kafka (Silver Parquet / Gold Delta Lake).

Deux modes :
  run (défaut) : lance les requêtes streaming (Silver + 3 fenêtres Gold), les suit puis les
                 arrête proprement (Ctrl+C ou P5_TIMEOUT_S), et enchaîne sur l'inspection.
      docker exec -it jupyter python notebooks/p5_pipeline.py
  inspect      : relectures BATCH uniquement (Silver, Gold Delta + DESCRIBE HISTORY,
                 offsets du checkpoint vs end offsets Kafka, contrôles de cohérence).
      docker exec -it jupyter python notebooks/p5_pipeline.py inspect

Prérequis : producteur en cours (topic trips), de préférence en temps accéléré pour que les
fenêtres de 10 min se ferment vite :
    docker exec -it jupyter python producer/producer.py --mode kafka --rate 20 --speed 10 --bootstrap kafka:9092 --stations data/stations.json

Contrôle de cohérence sur l'historique complet (topic dédié trips_replay) :
    docker exec -it jupyter python producer/replay_history.py
    docker exec -it -e P5_TOPIC=trips_replay jupyter python notebooks/p5_pipeline.py

Variables d'environnement (facultatives) :
    P5_TOPIC              topic lu (défaut trips). Autre topic -> chemins suffixés (_trips_replay)
    P5_STARTING_OFFSETS   earliest (défaut) | latest  - seulement au 1er démarrage du checkpoint
    P5_MAX_OFFSETS        messages max par micro-batch et par requête (défaut 5000)
    P5_TRIGGER            intervalle des micro-batches (défaut "30 seconds")
    P5_WATERMARK          retard toléré (défaut "10 minutes")
    P5_QUERIES            requêtes à lancer (défaut silver,tumbling,sliding,session)
    P5_TIMEOUT_S          arrêt automatique après N s (défaut 900 ; 0 = jusqu'à Ctrl+C)
    P5_RESET              1 = supprime checkpoints ET sorties de la Partie 5 avant de démarrer
"""
import os
import sys
import time
from datetime import datetime, timezone

from pyspark.sql import functions as F

from p4_streaming import monitor, parse_trips
from pedali_common import (BRONZE, CHECKPOINTS, DELTA_CONF, GOLD, KAFKA_BOOTSTRAP, PKG_DELTA,
                           PKG_KAFKA, SILVER, TOPIC, TRIP_SCHEMA, VALID_CITIES, VALID_STATUSES,
                           checkpoint_offsets, delete_path, get_spark, kafka_end_offsets,
                           path_exists, read_stations)

TOPIC_IN = os.getenv("P5_TOPIC", TOPIC)
SUFFIX = "" if TOPIC_IN == TOPIC else f"_{TOPIC_IN}"
STARTING_OFFSETS = os.getenv("P5_STARTING_OFFSETS", "earliest")
MAX_OFFSETS = int(os.getenv("P5_MAX_OFFSETS", "5000"))
TRIGGER = os.getenv("P5_TRIGGER", "30 seconds")
WATERMARK = os.getenv("P5_WATERMARK", "10 minutes")
QUERIES = [q.strip() for q in os.getenv("P5_QUERIES", "silver,tumbling,sliding,session").split(",")]
TIMEOUT_S = int(os.getenv("P5_TIMEOUT_S", "900")) or 10 ** 9
RESET = os.getenv("P5_RESET", "0") == "1"
GOLD_FORMAT = os.getenv("P5_GOLD_FORMAT", "delta")   # delta (rendu) ; parquet = tests sans Delta

SILVER_OUT = f"{SILVER}/trips_clean{SUFFIX}"
GOLD_OUT = {
    "tumbling": f"{GOLD}/kpi_city_10min{SUFFIX}",          # demandé par l'énoncé (Delta)
    "sliding": f"{GOLD}/kpi_city_sliding_10min_5min{SUFFIX}",
    "session": f"{GOLD}/kpi_user_sessions{SUFFIX}",
}
CKPT_BASE = f"{CHECKPOINTS}/p5{SUFFIX}"
CKPT = {name: f"{CKPT_BASE}/{name}" for name in ("silver", "tumbling", "sliding", "session")}
HISTORY = f"{BRONZE}/history/trips_history.jsonl"
SORTIES = os.getenv("P5_SORTIES", "/opt/pedali/report/sorties")
CHECK_GROUP = f"pedali-p5-checkpoint{SUFFIX}"           # groupe Kafka « miroir » (voir inspect)

SPARK_CONF = {
    **DELTA_CONF,                                  # extension + catalogue Delta Lake
    "spark.sql.shuffle.partitions": "4",           # 4 cœurs : 4 partitions d'état par requête
    "spark.cores.max": "4",
    "spark.sql.session.timeZone": "UTC",           # date et fenêtres calculées en UTC
    "spark.sql.streaming.metricsEnabled": "true",
}



def trip_band():
    """Tranches de durée sans UDF (même règle qu'en Partie 3) ; null si le trajet n'est pas ENDED."""
    return (F.when(F.col("duration_s").isNull(), F.lit(None).cast("string"))
            .when(F.col("duration_s") < 600, "court")
            .when(F.col("duration_s") <= 1800, "moyen")
            .otherwise("long"))


def is_ended():
    return F.col("status") == "ENDED"


def flag(cond):
    return F.when(cond, 1).otherwise(0)


# ---------------------------------------------------------------- Source
def read_kafka(spark):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", TOPIC_IN)
            .option("startingOffsets", STARTING_OFFSETS)
            .option("maxOffsetsPerTrigger", MAX_OFFSETS)
            # Nom lisible des groupes Kafka créés par Spark (kafka-consumer-groups.sh --list).
            # Spark n'y committe AUCUN offset : la vérité est dans le checkpoint.
            .option("groupIdPrefix", "pedali-p5")
            .option("failOnDataLoss", "false")
            .load())


# ---------------------------------------------------------------- 1. Nettoyage + dédoublonnage
def clean(trips):
    """Watermark + filtres de validité + dédoublonnage borné dans le temps.

    dropDuplicates garde en mémoire (state store) les clés déjà vues. Sans watermark, cet
    état grossirait indéfiniment (une clé par événement, pour toujours). En ajoutant la
    colonne de watermark event_ts à la clé, Spark sait qu'une clé dont event_ts est plus
    ancien que le watermark ne peut plus revenir : il la purge à chaque batch. Contrepartie :
    une ligne plus en retard que le watermark est écartée (voir numRowsDroppedByWatermark).
    Les doublons de producer.py sont des copies exactes : (trip_id, status, event_ts) suffit.
    (Spark 3.5 propose aussi dropDuplicatesWithinWatermark(["trip_id", "status"]).)
    """
    return (trips.withWatermark("event_ts", WATERMARK)
            .filter(F.col("trip_id").isNotNull() & F.col("event_ts").isNotNull())
            .filter(F.col("status").isin(VALID_STATUSES) & F.col("city").isin(VALID_CITIES))
            .dropDuplicates(["trip_id", "status", "event_ts"]))


# ---------------------------------------------------------------- 2. Enrichissement stream-static
def enrich(spark, cleaned):
    """Jointure stream-static avec le référentiel (petit : broadcast) + trip_band + date.

    Jointure LEFT : un événement dont la station est inconnue est conservé (district et
    zone_type = "inconnu", start_known = false) au lieu d'être perdu silencieusement.
    """
    stations = read_stations(spark)
    start = F.broadcast(stations.select(
        F.col("station_id").alias("start_station"), "district", "zone_type",
        F.col("capacity").alias("start_capacity")))
    end = F.broadcast(stations.select(F.col("station_id").alias("end_station"),
                                      F.lit(True).alias("end_known")))
    return (cleaned.join(start, "start_station", "left")
            .join(end, "end_station", "left")
            .withColumn("start_known", F.col("zone_type").isNotNull())
            # end_known n'a de sens que pour ENDED (end_station est null sinon)
            .withColumn("end_known", F.when(is_ended(), F.coalesce("end_known", F.lit(False))))
            .withColumn("district", F.coalesce("district", F.lit("inconnu")))
            .withColumn("zone_type", F.coalesce("zone_type", F.lit("inconnu")))
            .withColumn("trip_band", trip_band())
            .withColumn("date", F.to_date("event_ts")))


# ---------------------------------------------------------------- 4. Fenêtres
def kpi_tumbling(df):
    """Fenêtre fixe de 10 min par ville : trajets terminés, CA, durée moyenne."""
    return (df.groupBy(F.window("event_ts", "10 minutes").alias("w"), "city")
            .agg(F.count("*").alias("nb_evenements"),
                 F.sum(flag(is_ended())).alias("nb_trajets_termines"),
                 F.round(F.sum(F.when(is_ended(), F.col("price_mad"))), 2).alias("ca_mad"),
                 F.round(F.avg(F.when(is_ended(), F.col("duration_s"))), 1).alias("duree_moy_s"),
                 F.sum(flag(F.col("status") == "FAULT_REPORTED")).alias("nb_pannes"),
                 F.sum(flag(F.col("status") == "CANCELLED")).alias("nb_annulations"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "city", "nb_evenements", "nb_trajets_termines", "ca_mad", "duree_moy_s",
                    "nb_pannes", "nb_annulations"))


def kpi_sliding(df):
    """Fenêtre glissante de 10 min, pas de 5 min : taux de pannes et d'annulation.

    Dénominateur = trajets commencés dans la fenêtre (événements RESERVED) : rapporter les
    pannes au nombre total d'événements (~3 par trajet) diluerait le taux.
    Chaque événement appartient à 2 fenêtres (10 / 5).
    """
    started = F.sum(flag(F.col("status") == "RESERVED"))
    faults = F.sum(flag(F.col("status") == "FAULT_REPORTED"))
    cancels = F.sum(flag(F.col("status") == "CANCELLED"))
    return (df.groupBy(F.window("event_ts", "10 minutes", "5 minutes").alias("w"), "city")
            .agg(F.count("*").alias("nb_evenements"), started.alias("nb_trajets_commences"),
                 faults.alias("nb_pannes"), cancels.alias("nb_annulations"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "city", "nb_evenements", "nb_trajets_commences", "nb_pannes", "nb_annulations",
                    F.round(F.col("nb_pannes") / F.col("nb_trajets_commences"), 4).alias("taux_pannes"),
                    F.round(F.col("nb_annulations") / F.col("nb_trajets_commences"), 4)
                    .alias("taux_annulation")))


def kpi_sessions(df):
    """Fenêtre de session par usager : une session se ferme après 5 min sans événement.

    Une session regroupe les trajets enchaînés (ENDED puis RESERVED du suivant < 5 min).
    NB : un trajet de plus de 5 min sans événement intermédiaire coupe la session entre
    UNLOCKED et ENDED ; on compte donc les trajets distincts vus dans la session.
    """
    return (df.groupBy(F.session_window("event_ts", "5 minutes").alias("s"), "city", "user_id")
            .agg(F.count("*").alias("nb_evenements"),
                 F.size(F.collect_set("trip_id")).alias("nb_trajets_session"),
                 F.sum(flag(is_ended())).alias("nb_trajets_termines"),
                 F.min("event_ts").alias("premier_evenement"),
                 F.max("event_ts").alias("dernier_evenement"))
            .select(F.col("s.start").alias("session_start"), F.col("s.end").alias("session_end"),
                    "city", "user_id", "nb_evenements", "nb_trajets_session", "nb_trajets_termines",
                    (F.unix_timestamp("dernier_evenement") - F.unix_timestamp("premier_evenement"))
                    .alias("duree_active_s"),
                    (F.unix_timestamp(F.col("s.end")) - F.unix_timestamp(F.col("s.start")))
                    .alias("duree_session_s")))


def start_queries(spark, kafka_df):
    enriched = enrich(spark, clean(parse_trips(kafka_df)))
    queries = []
    if "silver" in QUERIES:
        # ------------------------------------------------------------ 3. Sink Silver Parquet
        # Sink fichier : idempotent grâce au journal _spark_metadata (un batch rejoué après
        # panne réécrit les mêmes fichiers logiques, les lecteurs ne voient que les commits).
        queries.append(enriched.writeStream.queryName("p5_silver_trips_clean")
                       .format("parquet").outputMode("append")
                       .partitionBy("city", "date")
                       .option("path", SILVER_OUT)
                       .option("checkpointLocation", CKPT["silver"])
                       .trigger(processingTime=TRIGGER)
                       .start())
    builders = {"tumbling": kpi_tumbling, "sliding": kpi_sliding, "session": kpi_sessions}
    for name, build in builders.items():
        if name not in QUERIES:
            continue
        # ------------------------------------------------------------ 5. Sinks Gold (Delta)
        # append + watermark : une fenêtre n'est écrite qu'UNE fois, quand watermark > fin de
        # fenêtre (résultat définitif). Delta : écriture transactionnelle, idempotente par
        # (queryId, epochId) -> un batch rejoué après panne n'est pas écrit deux fois.
        queries.append(build(enriched).writeStream.queryName(f"p5_gold_{name}")
                       .format(GOLD_FORMAT).outputMode("append")
                       .option("path", GOLD_OUT[name])
                       .option("checkpointLocation", CKPT[name])
                       .trigger(processingTime=TRIGGER)
                       .start())
    return queries


# ---------------------------------------------------------------- Inspection (batch)
class Tee:
    """Duplique la sortie standard dans un fichier de report/sorties/ (preuve pour le rapport)."""

    def __init__(self, path):
        self.file = open(path, "w", encoding="utf-8")
        self.stdout = sys.stdout

    def write(self, data):
        self.stdout.write(data)
        self.file.write(data)

    def flush(self):
        self.stdout.flush()
        self.file.flush()


def show(df, n=20):
    """df.show() en passant par print (pour que Tee capture aussi les tableaux)."""
    print(df._jdf.showString(n, 0, False))


def inspect(spark):
    print("\n" + "=" * 78)
    print(f"INSPECTION Partie 5 - {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC - topic {TOPIC_IN}")
    print("=" * 78)

    # ------------------------------------------------------------ Silver
    if path_exists(spark, f"{SILVER_OUT}/_spark_metadata"):
        silver = spark.read.parquet(SILVER_OUT)     # ne lit que les fichiers commités
        total = silver.count()
        dup_key = total - silver.dropDuplicates(["trip_id", "status", "event_ts"]).count()
        dup_off = total - silver.dropDuplicates(["kafka_partition", "kafka_offset"]).count()
        ended = silver.filter(is_ended())
        print(f"\n[Silver] {SILVER_OUT}")
        print(f"  lignes                                   : {total}")
        print(f"  doublons (trip_id, status, event_ts)     : {dup_key}")
        print(f"  doublons (partition, offset Kafka)       : {dup_off}   <- 0 = aucun message écrit 2 fois")
        print(f"  trajets ENDED distincts                  : {ended.select('trip_id').distinct().count()}")
        print(f"  départs de station inconnue / arrivées inconnues (ENDED) : "
              f"{silver.filter(~F.col('start_known')).count()} / "
              f"{ended.filter(~F.col('end_known')).count()}")
        print("  Répartition par ville et statut :")
        show(silver.groupBy("city").pivot("status", VALID_STATUSES).count().orderBy("city"))
        print("  CA et durée moyenne par ville (ENDED) :")
        show(ended.groupBy("city").agg(F.countDistinct("trip_id").alias("trajets"),
                                       F.round(F.sum("price_mad"), 2).alias("ca_mad"),
                                       F.round(F.avg("duration_s"), 1).alias("duree_moy_s"))
             .orderBy("city"))
        print("  Partitions city / date écrites :")
        show(silver.groupBy("city", "date").count().orderBy("date", "city"), 40)
        # Preuve de reprise : nombre de messages par minute d'INGESTION Kafka. Les messages
        # publiés pendant l'arrêt du pipeline doivent apparaître après le redémarrage.
        print("  Messages par minute d'ingestion Kafka (20 dernières minutes présentes) :")
        per_min = (silver.groupBy(F.date_trunc("minute", "kafka_ts").alias("minute_kafka"))
                   .agg(F.count("*").alias("lignes"),
                        F.min("kafka_offset").alias("offset_min"),
                        F.max("kafka_offset").alias("offset_max"))
                   .orderBy(F.desc("minute_kafka")).limit(20).orderBy("minute_kafka"))
        show(per_min, 20)
    else:
        silver = None
        print(f"\n[Silver] pas encore de données dans {SILVER_OUT}")

    # ------------------------------------------------------------ Gold Delta + historique
    for name, path in GOLD_OUT.items():
        print(f"\n[Gold {name}] {path}")
        if not path_exists(spark, path):
            print("  table absente (requête non lancée, ou aucune fenêtre encore fermée)")
            continue
        gold = spark.read.format(GOLD_FORMAT).load(path)
        n = gold.count()
        print(f"  lignes : {n}")
        if n == 0:
            print("  0 ligne : aucune fenêtre fermée. Le watermark doit dépasser la fin des fenêtres :"
                  " laisser tourner, accélérer le producteur (--speed 10) ou envoyer un poussoir"
                  " (producer/inject_events.py push).")
        order = "session_start" if name == "session" else "window_start"
        if name == "tumbling" and n:
            show(gold.orderBy(F.desc(order), "city").limit(12))
            show(gold.agg(F.count("*").alias("fenetres"), F.min(order).alias("premiere"),
                          F.max(order).alias("derniere"),
                          F.sum("nb_trajets_termines").alias("trajets_termines"),
                          F.round(F.sum("ca_mad"), 2).alias("ca_mad")))
        elif name == "sliding" and n:
            show(gold.orderBy(F.desc(order), "city").limit(8))
        elif name == "session" and n:
            show(gold.groupBy("nb_trajets_session").agg(
                F.count("*").alias("sessions"),
                F.round(F.avg("duree_active_s"), 0).alias("duree_active_moy_s"))
                .orderBy("nb_trajets_session"))
        if GOLD_FORMAT == "delta":
            print("  DESCRIBE HISTORY :")
            hist = spark.sql(f"DESCRIBE HISTORY delta.`{path}`")
            show(hist.select("version", "timestamp", "operation",
                             F.col("operationParameters")["outputMode"].alias("outputMode"),
                             F.col("operationParameters")["epochId"].alias("epochId"),
                             F.col("operationMetrics")["numOutputRows"].alias("numOutputRows"))
                 .orderBy(F.desc("version")), 15)

    # ------------------------------------------------------------ 6. Offsets : checkpoint vs Kafka
    print("\n[Offsets] checkpoint (source de vérité) vs end offsets du topic Kafka")
    try:
        ends = kafka_end_offsets(TOPIC_IN)
    except Exception as exc:                        # noqa: BLE001 - Kafka arrêté, etc.
        ends = {}
        print(f"  Kafka injoignable : {exc}")
    print(f"  end offsets {TOPIC_IN} : {ends}  (total {sum(ends.values())} messages)")
    silver_offsets = {}
    for name, ckpt in CKPT.items():
        batch, offs = checkpoint_offsets(spark, ckpt)
        if batch is None:
            continue
        parts = offs.get(TOPIC_IN, {})
        lag = {p: ends.get(p, 0) - o for p, o in parts.items()} if ends else {}
        print(f"  {name:<9} dernier batch commité = {batch:<5} offsets = {parts}  retard = {lag}")
        if name == "silver":
            silver_offsets = parts
    print("  (fichier lu : <checkpoint>/offsets/<dernier batch de commits/>, 3e ligne)")
    # Spark ne committe pas ses offsets dans Kafka : kafka-consumer-groups.sh --describe
    # sur les groupes pedali-p5-... n'affiche pas d'offset courant. Pour le montrer quand
    # même avec l'outil Kafka, on recopie les offsets du checkpoint Silver dans un groupe
    # « miroir » : --describe affiche alors CURRENT-OFFSET = checkpoint et le LAG.
    if silver_offsets and ends:
        try:
            from kafka import KafkaConsumer, TopicPartition
            from kafka.structs import OffsetAndMetadata
            consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
                                     group_id=CHECK_GROUP, enable_auto_commit=False)
            tps = [TopicPartition(TOPIC_IN, p) for p in silver_offsets]
            consumer.assign(tps)
            consumer.commit({tp: OffsetAndMetadata(silver_offsets[tp.partition], "p5 checkpoint")
                             for tp in tps})
            consumer.close()
            print(f"  offsets du checkpoint Silver recopiés dans le groupe Kafka « {CHECK_GROUP} »")
        except Exception as exc:                    # noqa: BLE001 - facultatif
            print(f"  (recopie dans un groupe Kafka impossible : {exc})")

    # ------------------------------------------------------------ 7. Cohérence avec le batch
    if silver is not None and SUFFIX and path_exists(spark, HISTORY):
        print("\n[Cohérence] streaming (Silver) vs calcul batch du jalon 1 sur le même historique")
        hist = (spark.read.schema(TRIP_SCHEMA).json(HISTORY)
                .filter(is_ended()).dropDuplicates(["trip_id"]))
        ref = hist.groupBy("city").agg(F.count("*").alias("batch_trajets"),
                                       F.round(F.sum("price_mad"), 2).alias("batch_ca"))
        got = (silver.filter(is_ended()).dropDuplicates(["trip_id"]).groupBy("city")
               .agg(F.count("*").alias("silver_trajets"),
                    F.round(F.sum("price_mad"), 2).alias("silver_ca")))
        cmp_df = (ref.join(got, "city", "full")
                  .withColumn("ecart_trajets", F.col("batch_trajets") - F.col("silver_trajets"))
                  .orderBy("city"))
        show(cmp_df)
        print(f"  total batch = {hist.count()} trajets ENDED distincts ; total Silver = "
              f"{silver.filter(is_ended()).select('trip_id').distinct().count()}")
        print("  Un écart > 0 = événements ENDED arrivés plus en retard que le watermark"
              f" ({WATERMARK}) : écartés par dropDuplicates. Relancer avec P5_WATERMARK='15 minutes'"
              " (retard max du producteur) doit l'annuler.")
        if path_exists(spark, GOLD_OUT["tumbling"]):
            g = spark.read.format(GOLD_FORMAT).load(GOLD_OUT["tumbling"])
            print(f"  Gold tumbling : {g.agg(F.sum('nb_trajets_termines')).first()[0]} trajets dans les"
                  " fenêtres fermées (les dernières fenêtres restent ouvertes sans poussoir)")


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "run"
    spark = get_spark(f"pedali-p5-{mode}", [PKG_KAFKA, PKG_DELTA], conf=SPARK_CONF)
    spark.sparkContext.setLogLevel("WARN")
    if mode == "run":
        if RESET:
            print("P5_RESET=1 : suppression des checkpoints et sorties de la Partie 5")
            for path in [CKPT_BASE, SILVER_OUT, *GOLD_OUT.values()]:
                delete_path(spark, path)
        print("=" * 78)
        print(f"Kafka {KAFKA_BOOTSTRAP} / {TOPIC_IN} | startingOffsets={STARTING_OFFSETS} "
              f"(ignoré si checkpoint) | maxOffsetsPerTrigger={MAX_OFFSETS} | trigger={TRIGGER}")
        print(f"watermark={WATERMARK} | requêtes={QUERIES} | arrêt dans {TIMEOUT_S} s ou Ctrl+C")
        for name, ckpt in CKPT.items():
            batch, offs = checkpoint_offsets(spark, ckpt)
            if batch is not None:
                print(f"  reprise {name:<9}: dernier batch commité {batch}, offsets {offs.get(TOPIC_IN)}")
        print("=" * 78)
        queries = start_queries(spark, read_kafka(spark))
        monitor(spark, queries, timeout_s=TIMEOUT_S, every_s=30,
                log_path=f"{SORTIES}/p5_progress{SUFFIX}.jsonl")
    stamp = datetime.now().strftime("%H%M%S")
    try:
        sys.stdout = Tee(f"{SORTIES}/p5_inspect{SUFFIX}_{stamp}.txt")
    except OSError:
        pass
    inspect(spark)
    if isinstance(sys.stdout, Tee):
        print(f"\n(sortie copiée dans {sys.stdout.file.name})")
        sys.stdout.flush()
        sys.stdout = sys.stdout.stdout
    spark.stop()


if __name__ == "__main__":
    main()
