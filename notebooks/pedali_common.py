"""Configuration commune : chemins du lake, schémas et création de la SparkSession.

Utilisé par toutes les parties (p1 à p6). Les ajouts du jalon 2 (paramètre `conf`,
schémas partagés, lecture des stations, outils checkpoint/Kafka) sont rétrocompatibles :
get_spark("nom") et get_spark("nom", [PKG_KAFKA]) se comportent comme au jalon 1.
"""
import json
import os

from pyspark.sql import SparkSession
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType)

# Jars compatibles Spark 3.5.3 / Scala 2.12
PKG_S3A = "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"
PKG_KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
PKG_DELTA = "io.delta:delta-spark_2.12:3.2.1"
PKG_GRAPHFRAMES = "graphframes:graphframes:0.8.4-spark3.5-s_2.12"

LAKE = os.getenv("PEDALI_LAKE", "s3a://lake")
BRONZE = f"{LAKE}/bronze"
SILVER = f"{LAKE}/silver"
GOLD = f"{LAKE}/gold"
CHECKPOINTS = f"{LAKE}/checkpoints"

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = "trips"

# Référentiel stations : fichier du projet, monté sur le driver ET sur les workers
STATIONS_PATH = os.getenv("STATIONS_PATH", "file:///opt/pedali/data/stations.json")

# Configuration Delta Lake (Partie 5) : à passer dans get_spark(..., conf=DELTA_CONF)
DELTA_CONF = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
}

# ---------------------------------------------------------------- Schémas partagés
# Schéma d'un événement trajet (défini en Partie 3, réutilisé par from_json en Parties 4 et 5).
# event_time reste en texte ISO 8601 puis est converti : un format inattendu donne null
# au lieu de casser la lecture.
TRIP_SCHEMA = StructType([
    StructField("trip_id", StringType()),
    StructField("user_id", StringType()),
    StructField("vehicle_id", StringType()),
    StructField("vehicle_type", StringType()),
    StructField("start_station", StringType()),
    StructField("end_station", StringType()),
    StructField("city", StringType()),
    StructField("status", StringType()),
    StructField("duration_s", IntegerType()),
    StructField("distance_km", DoubleType()),
    StructField("battery_pct", IntegerType()),
    StructField("price_mad", DoubleType()),
    StructField("event_time", StringType()),
])

STATION_SCHEMA = StructType([
    StructField("station_id", StringType()),
    StructField("name", StringType()),
    StructField("city", StringType()),
    StructField("district", StringType()),
    StructField("zone_type", StringType()),
    StructField("capacity", IntegerType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
])

VALID_CITIES = ["Casablanca", "Rabat", "Marrakech", "Tanger"]
VALID_STATUSES = ["RESERVED", "UNLOCKED", "ENDED", "CANCELLED", "FAULT_REPORTED"]


def get_spark(app_name, packages=(), conf=None):
    """SparkSession connectée au Master, avec accès à MinIO (S3A).

    packages : jars supplémentaires, ex. get_spark("p4", [PKG_KAFKA])
    conf     : dict de réglages supplémentaires (facultatif), ex.
               get_spark("p5", [PKG_KAFKA, PKG_DELTA], conf={**DELTA_CONF, ...})
    """
    builder = (SparkSession.builder
               .appName(app_name)
               .master(os.getenv("SPARK_MASTER", "spark://spark-master:7077"))
               .config("spark.driver.host", os.getenv("SPARK_DRIVER_HOST", "jupyter"))
               .config("spark.jars.packages", ",".join([PKG_S3A, *packages]))
               .config("spark.jars.repositories", "https://repos.spark-packages.org/")
               .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
               .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ROOT_USER", "minioadmin"))
               .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"))
               .config("spark.hadoop.fs.s3a.path.style.access", "true")
               .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false"))
    for key, value in (conf or {}).items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def read_stations(spark, path=STATIONS_PATH):
    """Lit stations.json, qu'il soit un tableau JSON ou un objet JSON par ligne (JSONL).

    Le stations.json fourni avec producer.py est en JSONL : avec option("multiLine", True),
    Spark n'en lirait que la 1re ligne (1 station au lieu de 400). On regarde donc le
    1er caractère du fichier pour choisir le bon mode, toujours avec le schéma explicite.
    """
    first = spark.read.text(path, wholetext=True).first()[0].lstrip()[:1]
    return (spark.read.schema(STATION_SCHEMA)
            .option("multiLine", first == "[")
            .json(path))


# ---------------------------------------------------------------- Outils (jalon 2)
def hadoop_path(spark, path):
    """(FileSystem, Path) Hadoop pour un chemin s3a:// ou file:// (via la JVM du driver)."""
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), p


def delete_path(spark, path):
    """Supprime un dossier du lake (ex. un checkpoint pour repartir de zéro)."""
    fs, p = hadoop_path(spark, path)
    if fs.exists(p):
        fs.delete(p, True)
        print(f"  supprimé : {path}")


def path_exists(spark, path):
    fs, p = hadoop_path(spark, path)
    return fs.exists(p)


def read_text_file(spark, path):
    """Contenu d'un petit fichier texte du lake (ex. un fichier offsets/ de checkpoint)."""
    fs, p = hadoop_path(spark, path)
    stream = fs.open(p)
    try:
        reader = spark.sparkContext._jvm.java.io.BufferedReader(
            spark.sparkContext._jvm.java.io.InputStreamReader(stream, "UTF-8"))
        lines = []
        line = reader.readLine()
        while line is not None:
            lines.append(line)
            line = reader.readLine()
        return "\n".join(lines)
    finally:
        stream.close()


def checkpoint_offsets(spark, checkpoint):
    """Derniers offsets Kafka COMMITTÉS dans un checkpoint Structured Streaming.

    Un checkpoint contient offsets/<n> (offsets prévus pour le batch n, écrits AVANT le
    traitement) et commits/<n> (écrit APRÈS le succès du batch). Le dernier batch commité
    est donc le plus grand n présent dans commits/ ; ses offsets sont dans offsets/<n>,
    3e ligne : {"trips": {"0": 1234, "1": ..., "2": ...}} = prochain offset à lire.
    Retourne (batch_id, {topic: {partition: offset}}) ou (None, {}).
    """
    fs, p = hadoop_path(spark, f"{checkpoint}/commits")
    if not fs.exists(p):
        return None, {}
    ids = [int(s.getPath().getName()) for s in fs.listStatus(p) if s.getPath().getName().isdigit()]
    if not ids:
        return None, {}
    last = max(ids)
    lines = read_text_file(spark, f"{checkpoint}/offsets/{last}").splitlines()
    offsets = json.loads(lines[2]) if len(lines) >= 3 else {}
    # source Kafka : {topic: {partition: offset}} ; les autres sources (fichiers...) sont ignorées
    return last, {t: {int(k): v for k, v in parts.items()}
                  for t, parts in offsets.items() if isinstance(parts, dict)}


def kafka_end_offsets(topic, bootstrap=KAFKA_BOOTSTRAP):
    """End offsets (= prochain offset qui sera écrit) de chaque partition, via kafka-python."""
    from kafka import KafkaConsumer, TopicPartition
    consumer = KafkaConsumer(bootstrap_servers=bootstrap.split(","))
    try:
        parts = sorted(consumer.partitions_for_topic(topic) or [])
        ends = consumer.end_offsets([TopicPartition(topic, p) for p in parts])
        return {tp.partition: off for tp, off in ends.items()}
    finally:
        consumer.close()
