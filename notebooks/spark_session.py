"""Fabrique de SparkSession commune aux notebooks.

Driver = conteneur jupyter, Cluster Manager = Spark Master standalone,
Executors = processus lancés sur spark-worker-1 et spark-worker-2.
Le stockage objet MinIO est accessible via le connecteur S3A (s3a://lake/...).
"""
import json
import os
import time
from contextlib import contextmanager

from pyspark.sql import SparkSession

SPARK_MASTER = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_KEY = os.environ.get("S3_ACCESS_KEY", "minioadmin")
S3_SECRET = os.environ.get("S3_SECRET_KEY", "minioadmin")
LAKE = "s3a://lake"
RESULTS_DIR = "/home/jovyan/work/results"

# Spark 3.5.0 est compilé avec Hadoop 3.3.4 -> hadoop-aws 3.3.4 + SDK AWS 1.12.262
PACKAGES = "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"
# Partie 4 : source/sink Kafka pour Structured Streaming (même version que Spark, Scala 2.12)
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
# Partie 6 : GraphFrames 0.9.3 (Maven Central, Spark 3.5 / Scala 2.12) ; côté Python : pip install graphframes-py==0.9.3
GRAPHFRAMES_PACKAGE = "io.graphframes:graphframes-spark3_2.12:0.9.3"
# Partie 5 : Delta Lake 3.2.0 (compatible Spark 3.5, Scala 2.12)
DELTA_PACKAGE = "io.delta:delta-spark_2.12:3.2.0"
DELTA_CONF = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
}


def get_spark(app_name: str, extra_packages: str = "", extra_conf: dict = None) -> SparkSession:
    packages = PACKAGES + ("," + extra_packages if extra_packages else "")
    builder = SparkSession.builder
    for k, v in (extra_conf or {}).items():
        builder = builder.config(k, v)
    spark = (
        builder.appName(app_name)
        .master(SPARK_MASTER)
        # Le Driver tourne dans le conteneur jupyter : les Executors doivent pouvoir le joindre
        .config("spark.driver.host", "jupyter")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.pyspark.python", "/opt/conda/bin/python")
        # 1 executor par worker (2 cœurs, 1 Go chacun)
        .config("spark.executor.memory", "1g")
        .config("spark.executor.cores", "2")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        # pas de barres de progression dans la sortie du Driver (lisibilité des sinks console)
        .config("spark.ui.showConsoleProgress", "false")
        # Connecteur S3A vers MinIO
        .config("spark.jars.packages", packages)
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


@contextmanager
def timed(label: str, store: dict):
    """Mesure le temps mural d'un bloc et l'enregistre dans `store[label]` (secondes)."""
    t0 = time.perf_counter()
    yield
    store[label] = round(time.perf_counter() - t0, 3)
    print(f"[timing] {label}: {store[label]:.3f} s")


def save_timings(name: str, timings: dict):
    os.makedirs(RESULTS_DIR, exist_ok=True)
    path = os.path.join(RESULTS_DIR, f"timings_{name}.json")
    with open(path, "w") as f:
        json.dump(timings, f, indent=2)
    print("timings enregistrés dans", path)


def load_timings(name: str) -> dict:
    path = os.path.join(RESULTS_DIR, f"timings_{name}.json")
    if not os.path.exists(path):
        return {}
    with open(path) as f:
        return json.load(f)


def stages_of_last_job(sc, group: str):
    """Retourne [(job_id, [stage_ids])] des jobs lancés sous un job group donné."""
    tracker = sc.statusTracker()
    out = []
    for jid in sorted(tracker.getJobIdsForGroup(group)):
        info = tracker.getJobInfo(jid)
        out.append((jid, list(info.stageIds) if info else []))
    return out
