# %% [markdown]
# # Partie 4 — Structured Streaming depuis Kafka
#
# Passage du batch au temps réel : `producer.py --mode kafka --rate 20` publie ~20 événements/s
# dans le topic `orders` (3 partitions) ; Spark lit le topic comme une **table infinie** et
# traite chaque nouveau lot de lignes en **micro-batch**.
#
# **Avant d'exécuter ce notebook** (2 terminaux PowerShell, depuis le dossier du projet) :
# ```
# # terminal 1 : producteur (laisser tourner)
# docker compose exec jupyter pip install -q kafka-python
# docker compose exec jupyter python work/data/producer.py --mode kafka --rate 20 --bootstrap kafka:9092
# # terminal 2 : sorties des sinks console (captures « plusieurs micro-batches »)
# docker compose logs -f --since 1m jupyter
# ```
# Le sink `console` écrit sur la sortie standard du **Driver** (le processus du kernel),
# pas dans le notebook : c'est le terminal 2 qui affiche les micro-batches.
#
# Une seule application Spark à la fois sur le cluster : fermer les sessions des notebooks
# précédents (`spark.stop()` ou *Kernel → Shut Down Kernel*).

# %%
import json
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType, TimestampType)

from spark_session import get_spark, LAKE, KAFKA_PACKAGE

spark = get_spark("P4-structured-streaming", extra_packages=KAFKA_PACKAGE)
sc = spark.sparkContext
# 4 partitions de shuffle (= 4 cœurs) : moins de tâches et de fichiers d'état par micro-batch
spark.conf.set("spark.sql.shuffle.partitions", "4")

BOOTSTRAP = "kafka:9092"
TOPIC = "orders"
BRONZE = f"{LAKE}/bronze/orders_raw"
CKPT = f"{LAKE}/checkpoints"
print(spark.version, sc.master, sc.appName)

# %% [markdown]
# ## 1. Lecture du topic `orders` avec `spark.readStream.format("kafka")`
# Chaque ligne de la table infinie est un message Kafka : `key`, `value` (binaire), `topic`,
# `partition`, `offset`, `timestamp`. `maxOffsetsPerTrigger` borne la taille d'un micro-batch.

# %%
def kafka_stream(starting_offsets="latest"):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", TOPIC)
            .option("startingOffsets", starting_offsets)
            .option("maxOffsetsPerTrigger", 2000)
            .option("failOnDataLoss", "false")
            .load())

raw = kafka_stream()
print("isStreaming :", raw.isStreaming)
raw.printSchema()

# %% [markdown]
# ## 2. `from_json` avec le schéma de la Partie 3
# Même `StructType` qu'en Partie 3 : la colonne `value` (octets) est convertie en chaîne,
# puis en colonnes typées. Un message illisible donne une ligne `null` (pas d'échec du flux).

# %%
orders_schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("restaurant_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("amount_mad", DoubleType(), True),
    StructField("items_count", IntegerType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("courier_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
])
JSON_OPTS = {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ss[.SSS]XXX"}

def parse(df):
    return (df.select(F.col("partition"), F.col("offset"),
                      F.col("timestamp").alias("kafka_ts"),
                      F.from_json(F.col("value").cast("string"), orders_schema, JSON_OPTS).alias("o"))
              .select("partition", "offset", "kafka_ts", "o.*"))

orders = parse(raw)
orders.printSchema()

# %% [markdown]
# ## 3. Flux brut dans un sink console (`outputMode("append")`)
# Append : chaque micro-batch n'affiche que les **nouvelles** lignes. Trigger toutes les 10 s.
# → Regarder le terminal 2 (`docker compose logs -f jupyter`) : `Batch: 0`, `Batch: 1`, …

# %%
q_console_raw = (orders.writeStream
                 .queryName("console_raw")
                 .format("console")
                 .outputMode("append")
                 .option("numRows", 10)
                 .option("truncate", "false")
                 .trigger(processingTime="10 seconds")
                 .start())

# %% [markdown]
# ## 4. En parallèle : flux brut (JSON) dans la couche Bronze, checkpoint dédié
# On conserve le message **tel que lu dans Kafka** (`value` en texte) + ses métadonnées
# (partition, offset, horodatage Kafka). `startingOffsets = earliest` : la Bronze reçoit tout
# l'historique du topic. Le checkpoint `checkpoints/bronze_orders_raw/` mémorise les offsets
# déjà écrits : après un redémarrage, le flux reprend là où il s'était arrêté.

# %%
bronze_df = (kafka_stream("earliest")
             .select(F.col("key").cast("string").alias("key"),
                     F.col("value").cast("string").alias("value"),
                     "topic", "partition", "offset",
                     F.col("timestamp").alias("kafka_ts"),
                     F.to_date("timestamp").alias("ingest_date")))

q_bronze = (bronze_df.writeStream
            .queryName("bronze_orders_raw")
            .format("json")
            .outputMode("append")
            .option("path", BRONZE)
            .option("checkpointLocation", f"{CKPT}/bronze_orders_raw")
            .partitionBy("ingest_date")
            .trigger(processingTime="30 seconds")
            .start())

# %% [markdown]
# ## 5. Nombre de commandes par ville et par statut (`outputMode("complete")`)
# Agrégation **avec état** : Spark garde les compteurs entre les micro-batches (state store) ;
# en mode complete, toute la table de résultat est réaffichée à chaque micro-batch.

# %%
counts = (orders.filter(F.col("order_id").isNotNull())
          .groupBy("city", "status").count()
          .orderBy("city", "status"))

q_console_counts = (counts.writeStream
                    .queryName("console_counts")
                    .format("console")
                    .outputMode("complete")
                    .option("numRows", 30)
                    .option("truncate", "false")
                    .trigger(processingTime="15 seconds")
                    .start())

# %% [markdown]
# ### Suivi des requêtes depuis le notebook
# `lastProgress` donne, par micro-batch : nombre de lignes lues, débit, durée, offsets.

# %%
time.sleep(40)
for q in spark.streams.active:
    p = q.lastProgress or {}
    print(f"{q.name:<20} batch={p.get('batchId')} lignes={p.get('numInputRows')} "
          f"débit={p.get('processedRowsPerSecond', 0):.1f} l/s  durée={p.get('durationMs', {}).get('triggerExecution')} ms")

# %% [markdown]
# ## 6. Watermark de 10 minutes sur `event_time`
# Le watermark vaut `max(event_time) vu jusqu'ici − 10 min`. Pour une agrégation par fenêtre
# d'**event time**, un événement dont `event_time` est **plus ancien que le watermark** est
# ignoré (compté dans `numRowsDroppedByWatermark`) : la fenêtre correspondante est déjà
# considérée comme close, son état a été libéré.
#
# Requête : commandes par ville sur des fenêtres de 5 minutes, mode **update**
# (seules les fenêtres modifiées sont affichées).

# %%
windowed = (orders.filter(F.col("order_id").isNotNull())
            .withWatermark("event_time", "10 minutes")
            .groupBy(F.window("event_time", "5 minutes"), "city")
            .agg(F.count("*").alias("n_events"), F.collect_set("order_id").alias("ids"))
            .select(F.col("window.start").alias("win_start"), F.col("window.end").alias("win_end"),
                    "city", "n_events",
                    # n'affiche que nos événements de test (sinon des milliers d'identifiants)
                    F.filter("ids", lambda x: x.startswith("LATE")).alias("test_ids")))

q_watermark = (windowed.writeStream
               .queryName("console_watermark")
               .format("console")
               .outputMode("update")
               .option("numRows", 40)
               .option("truncate", "false")
               .trigger(processingTime="15 seconds")
               .start())

# %% [markdown]
# ### Expérience : deux événements injectés à la main dans Kafka
# Laisser tourner ~1 minute (le watermark doit avancer), puis publier :
# - `LATE-05MIN` : `event_time` = maintenant − 5 min (**dans** la tolérance de 10 min) ;
# - `LATE-15MIN` : `event_time` = maintenant − 15 min (**au-delà** du watermark).
#
# Ils portent la ville `Rabat`. On les écrit avec le **sink Kafka de Spark** (batch).

# %%
time.sleep(60)
def watermark_of(q):
    p = q.lastProgress or {}
    return p.get("eventTime", {}).get("watermark"), p.get("eventTime", {}).get("max")

wm, mx = watermark_of(q_watermark)
print("Avant injection  -> watermark :", wm, "| max(event_time) :", mx)

now = datetime.now(timezone.utc)
def late_event(order_id, minutes):
    return {"order_id": order_id, "restaurant_id": "R-001", "customer_id": "C-00001",
            "city": "Rabat", "status": "CREATED", "amount_mad": 100.0, "items_count": 1,
            "distance_km": 1.0, "courier_id": "L-RAB-01",
            "event_time": (now - timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")}

test_events = [late_event("LATE-05MIN", 5), late_event("LATE-15MIN", 15)]
for e in test_events:
    print("injecté :", e["order_id"], "event_time =", e["event_time"])
(spark.createDataFrame([(e["order_id"], json.dumps(e)) for e in test_events], ["key", "value"])
      .write.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP)
      .option("topic", TOPIC).save())

# %% [markdown]
# ### Résultat
# Attendre 2 micro-batches puis lire la progression de la requête :
# `LATE-05MIN` apparaît dans la console (colonne `test_ids` de sa fenêtre Rabat),
# `LATE-15MIN` n'apparaît jamais : son `event_time` est antérieur au watermark.
# `numRowsDroppedByWatermark` compte aussi les retards de plus de 10 min **générés par le
# producteur** : ce compteur n'est donc pas égal à 1, il augmente avec le flux.

# %%
time.sleep(35)
dropped = []
for p in q_watermark.recentProgress:
    for op in p.get("stateOperators", []):
        if op.get("numRowsDroppedByWatermark", 0):
            dropped.append((p["batchId"], op["numRowsDroppedByWatermark"], p["eventTime"].get("watermark")))
print("micro-batches avec lignes rejetées (batchId, lignes, watermark) :", dropped)
wm, mx = watermark_of(q_watermark)
print("Après injection  -> watermark :", wm, "| max(event_time) :", mx)
for e in test_events:
    ts = e["event_time"]
    print(f"{e['order_id']} event_time={ts} -> "
          f"{'ACCEPTÉ (event_time >= watermark)' if wm and ts >= wm[:19] + 'Z' else 'REJETÉ (event_time < watermark)'}")

# %% [markdown]
# Les événements en retard **générés par le producteur** (retard de 1 à 15 min) suivent la même
# règle : ceux de plus de ~10 min de retard sont rejetés dans les agrégations fenêtrées
# (voir `numRowsDroppedByWatermark` sur l'ensemble des micro-batches ci-dessous).
# Remarque : sans opérateur avec état, le watermark n'a aucun effet (le sink console brut et la
# Bronze conservent tous les événements, y compris les très en retard).

# %%
total_dropped = sum(op.get("numRowsDroppedByWatermark", 0)
                    for p in q_watermark.recentProgress for op in p.get("stateOperators", []))
print("lignes rejetées par le watermark sur les", len(q_watermark.recentProgress),
      "derniers micro-batches :", total_dropped)
print(json.dumps(q_watermark.lastProgress, indent=1)[:2500])

# %% [markdown]
# ## 7. Captures pour le rapport
# - terminal 2 : plusieurs `Batch: n` du sink `console_raw` (append), de `console_counts`
#   (complete) et de `console_watermark` (update, avec `LATE-05MIN`) ;
# - Spark UI http://localhost:4040 → onglet **Structured Streaming** (4 requêtes actives,
#   débit d'entrée / de traitement, durée des micro-batches) ;
# - Bronze : `docker compose exec mc mc ls --recursive local/lake/bronze/orders_raw/`
#   et `local/lake/checkpoints/bronze_orders_raw/`.

# %%
print(spark.read.json(BRONZE).count(), "messages dans la Bronze")
spark.read.json(BRONZE).show(3, truncate=60)

# %%
# Arrêt propre de toutes les requêtes (APRÈS les captures)
for q in spark.streams.active:
    q.stop()
spark.stop()
