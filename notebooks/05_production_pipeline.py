# %% [markdown]
# # Partie 5 — Pipeline de production Spark–Kafka
#
# Objectif : des indicateurs **fiables et durables**. Chaîne :
# Kafka `orders` → nettoyage + dédoublonnage (watermark) → enrichissement (jointure stream-static)
# → **Silver** Parquet (`lake/silver/orders_clean/`) → fenêtres → **Gold** Delta Lake (`lake/gold/kpi_city_10min/`).
#
# **Avant d'exécuter ce notebook** (comme en Partie 4) :
# ```
# # terminal 1 : producteur (laisser tourner pendant tout le notebook)
# docker compose exec jupyter pip install -q kafka-python
# docker compose exec jupyter python work/data/producer.py --mode kafka --rate 20 --bootstrap kafka:9092
# # terminal 2 : sorties des sinks console (fenêtres sliding et session)
# docker compose logs -f --since 1m jupyter
# ```
# Fermer les sessions Spark des autres notebooks (*Kernel → Shut Down Kernel*).
# Exécuter **cellule par cellule** : la section 6 demande une commande dans un terminal pendant l'arrêt.

# %%
import json
import time

from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType, TimestampType)

from spark_session import (get_spark, LAKE, KAFKA_PACKAGE, DELTA_PACKAGE, DELTA_CONF)

spark = get_spark("P5-production-pipeline",
                  extra_packages=KAFKA_PACKAGE + "," + DELTA_PACKAGE,
                  extra_conf=DELTA_CONF)
sc = spark.sparkContext
spark.conf.set("spark.sql.shuffle.partitions", "4")

BOOTSTRAP, TOPIC = "kafka:9092", "orders"
GROUP_ID = "p5-silver-pipeline"          # groupe Kafka de supervision de la requête Silver (section 6)
SILVER = f"{LAKE}/silver/orders_clean"
GOLD = f"{LAKE}/gold/kpi_city_10min"
CKPT = f"{LAKE}/checkpoints"
RESTAURANTS = f"{LAKE}/reference/restaurants.json"
print(spark.version, sc.master, sc.appName)

# %% [markdown]
# ## Source Kafka et schéma (repris des Parties 3 et 4)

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

def kafka_orders():
    return (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", BOOTSTRAP)
              .option("subscribe", TOPIC)
              .option("startingOffsets", "latest")   # 1er démarrage ; ensuite le checkpoint décide
              .option("maxOffsetsPerTrigger", 2000)
              .option("failOnDataLoss", "false")
            .load()
            .select(F.col("partition"), F.col("offset"),
                    F.from_json(F.col("value").cast("string"), orders_schema, JSON_OPTS).alias("o"))
            .select("partition", "offset", "o.*"))

# %% [markdown]
# ## 1. Nettoyage et dédoublonnage (`dropDuplicates` + watermark)
# Le producteur émet ~2 % de doublons exacts (même `order_id`, même `status`).
# Avec un simple `dropDuplicates(["order_id", "status"])`, Spark devrait garder **toutes** les clés
# vues depuis le démarrage : l'état grossirait sans fin. Combiné au watermark de 10 min,
# Spark 3.5 propose `dropDuplicatesWithinWatermark` : une clé est oubliée dès que le watermark
# a dépassé son `event_time`, ce qui borne l'état. Un doublon arrivant plus de 10 min après
# l'original serait conservé : ce n'est pas le cas du producteur (doublon émis immédiatement).

# %%
def clean(df):
    return (df.filter(F.col("order_id").isNotNull() & F.col("city").isNotNull()
                      & F.col("status").isNotNull() & F.col("event_time").isNotNull())
              .withWatermark("event_time", "10 minutes")
              .dropDuplicatesWithinWatermark(["order_id", "status"]))

# %% [markdown]
# ## 2. Enrichissement : jointure stream-static + `distance_band`
# Le référentiel `restaurants` (200 lignes) est une table **statique** lue une fois ; Spark la
# diffuse (broadcast) et la joint à chaque micro-batch du flux. `distance_band` reprend la
# version native `when/otherwise` de la Partie 3 (pas d'UDF Python).

# %%
restaurants = (spark.read.json(RESTAURANTS)
               .select("restaurant_id", F.col("name").alias("restaurant_name"), "category"))

def enrich(df):
    return (df.join(F.broadcast(restaurants), "restaurant_id", "left")
              .withColumn("distance_band",
                          F.when(F.col("distance_km") < 2, "court")
                           .when(F.col("distance_km") <= 5, "moyen")
                           .otherwise("long"))
              .withColumn("event_date", F.to_date("event_time")))

# %% [markdown]
# ## 3. Sink Silver : Parquet partitionné par `city` et `event_date`
# Sink fichier + checkpoint = **exactly-once** : le journal `_spark_metadata` ne valide les
# fichiers d'un micro-batch qu'une fois celui-ci terminé (un lot rejoué après panne réécrit
# les mêmes données et seul l'un des deux jeux de fichiers est référencé).

# %%
def start_silver():
    return (enrich(clean(kafka_orders()))
            .writeStream.queryName("silver_orders_clean")
            .format("parquet")
            .option("path", SILVER)
            .option("checkpointLocation", f"{CKPT}/silver_orders_clean")
            .partitionBy("city", "event_date")
            .outputMode("append")
            .trigger(processingTime="30 seconds")
            .start())

# %% [markdown]
# ### Supervision : publication des offsets traités dans un consumer group Kafka
# Le connecteur Kafka de Spark **ne valide aucun offset dans Kafka** : il lit les partitions par
# `assign()` et conserve les offsets dans son checkpoint, seule source de vérité pour la reprise.
# `kafka-consumer-groups.sh` ne voit donc rien. Pour superviser le retard (lag) avec les outils
# Kafka, un `StreamingQueryListener` recopie, après chaque micro-batch de la requête Silver, les
# offsets de fin dans le groupe `p5-silver-pipeline`. Ces offsets servent **uniquement à la
# supervision** : la reprise se fait toujours depuis le checkpoint.

# %%
from kafka import KafkaConsumer, TopicPartition
from kafka.structs import OffsetAndMetadata
from pyspark.sql.streaming import StreamingQueryListener

monitor = KafkaConsumer(bootstrap_servers=BOOTSTRAP, group_id=GROUP_ID, enable_auto_commit=False)

class OffsetsToKafkaGroup(StreamingQueryListener):
    def onQueryStarted(self, event): pass
    def onQueryIdle(self, event): pass
    def onQueryTerminated(self, event): pass
    def onQueryProgress(self, event):
        p = event.progress
        if p.name != "silver_orders_clean" or p.numInputRows == 0:
            return
        end = json.loads(p.sources[0].endOffset)[TOPIC]
        monitor.commit({TopicPartition(TOPIC, int(part)): OffsetAndMetadata(int(off), f"batch {p.batchId}", -1)
                        for part, off in end.items()})

spark.streams.addListener(OffsetsToKafkaGroup())
q_silver = start_silver()

# %% [markdown]
# ## 4. Fenêtrage
# ### a) Tumbling 10 min par ville : nombre de commandes et CA → Gold (section 5)
# Commandes = événements `CREATED` ; CA = somme des montants `DELIVERED`.

# %%
kpi_10min = (clean(kafka_orders())
             .groupBy(F.window("event_time", "10 minutes").alias("w"), "city")
             .agg(F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("n_orders"),
                  F.sum(F.when(F.col("status") == "DELIVERED", 1).otherwise(0)).alias("n_delivered"),
                  F.round(F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad"))
                                 .otherwise(0.0)), 2).alias("revenue_mad"))
             .select("city", F.col("w.start").alias("window_start"),
                     F.col("w.end").alias("window_end"), "n_orders", "n_delivered", "revenue_mad"))

# %% [markdown]
# ### b) Sliding 10 min, toutes les 5 min : taux d'annulation par ville
# Une même commande appartient à **deux** fenêtres qui se chevauchent.

# %%
cancel_rate = (clean(kafka_orders())
               .groupBy(F.window("event_time", "10 minutes", "5 minutes").alias("w"), "city")
               .agg(F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("created"),
                    F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("cancelled"))
               .select(F.col("w.start").alias("win_start"), F.col("w.end").alias("win_end"), "city",
                       "created", "cancelled",
                       F.round(100 * F.col("cancelled") / F.col("created"), 2).alias("cancel_rate_pct")))

q_sliding = (cancel_rate.writeStream.queryName("console_cancel_rate_sliding")
             .format("console").outputMode("update")
             .option("numRows", 24).option("truncate", "false")
             .trigger(processingTime="30 seconds").start())

# %% [markdown]
# ### c) Fenêtre de session par `courier_id` (inactivité de 5 min) : durée de travail d'un livreur
# Une session regroupe les événements d'un livreur tant que deux événements consécutifs sont
# séparés de moins de 5 min ; elle se ferme après 5 min sans activité. Les fenêtres de session
# ne supportent que le mode **append** en streaming : une session n'est émise qu'une fois close,
# c'est-à-dire quand le watermark (10 min) a dépassé sa fin.
# Avec ~240 livreurs et 20 évt/s, chaque livreur reçoit un événement toutes les ~12 s : aucune
# session ne se ferme pendant la démonstration et le sink reste vide. La même agrégation est
# donc aussi calculée en batch sur la Silver (fin du notebook) pour montrer les durées.

# %%
sessions = (clean(kafka_orders())
            .groupBy(F.session_window("event_time", "5 minutes").alias("s"), "courier_id")
            .agg(F.count("*").alias("n_events"),
                 F.approx_count_distinct("order_id").alias("n_orders"))
            .select("courier_id", F.col("s.start").alias("session_start"),
                    F.col("s.end").alias("session_end"),
                    F.round((F.col("s.end").cast("long") - F.col("s.start").cast("long")) / 60, 1)
                     .alias("duration_min"), "n_events", "n_orders"))

q_sessions = (sessions.writeStream.queryName("console_courier_sessions")
              .format("console").outputMode("append")
              .option("numRows", 20).option("truncate", "false")
              .trigger(processingTime="30 seconds").start())

# %% [markdown]
# ## 5. Sink Gold : KPI tumbling en Delta Lake (`lake/gold/kpi_city_10min/`)
# `foreachBatch` + **MERGE** sur la clé (`city`, `window_start`) : chaque micro-batch (mode update)
# fournit la valeur **complète** et à jour des fenêtres modifiées ; le MERGE les insère ou les
# remplace. Rejouer un micro-batch après une panne redonne exactement le même état :
# l'écriture est **idempotente**, et chaque MERGE est une transaction Delta (une version).

# %%
spark.sql(f"""
CREATE TABLE IF NOT EXISTS delta.`{GOLD}` (
  city STRING, window_start TIMESTAMP, window_end TIMESTAMP,
  n_orders LONG, n_delivered LONG, revenue_mad DOUBLE, batch_id LONG
) USING DELTA""")

def upsert_gold(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    batch_df.withColumn("batch_id", F.lit(batch_id)).createOrReplaceTempView("kpi_updates")
    batch_df.sparkSession.sql(f"""
        MERGE INTO delta.`{GOLD}` t
        USING kpi_updates s
        ON t.city = s.city AND t.window_start = s.window_start
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")

q_gold = (kpi_10min.writeStream.queryName("gold_kpi_city_10min")
          .foreachBatch(upsert_gold)
          .outputMode("update")
          .option("checkpointLocation", f"{CKPT}/gold_kpi_city_10min")
          .trigger(processingTime="30 seconds")
          .start())

# %% [markdown]
# ### Lecture batch de la table Gold et `DESCRIBE HISTORY`
# Attendre ~2 min (plusieurs micro-batches), puis relire la table.

# %%
time.sleep(120)
for q in spark.streams.active:
    p = q.lastProgress or {}
    print(f"{q.name:<28} batch={p.get('batchId')} lignes={p.get('numInputRows')} "
          f"durée={p.get('durationMs', {}).get('triggerExecution')} ms")

# %%
gold = spark.read.format("delta").load(GOLD)
print("lignes Gold :", gold.count())
gold.orderBy(F.desc("window_start"), "city").show(12, truncate=False)

# %%
spark.sql(f"DESCRIBE HISTORY delta.`{GOLD}`") \
     .select("version", "timestamp", "operation", "operationMetrics.numTargetRowsInserted",
             "operationMetrics.numTargetRowsUpdated") \
     .show(10, truncate=False)

# %% [markdown]
# ## 6. Offsets, checkpoint et consumer groups : arrêt puis reprise
# 1. On relève l'état de la requête Silver, puis on l'**arrête** (le producteur continue) ;
# 2. pendant les 2 minutes d'arrêt, exécuter dans un terminal :
#    `docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group p5-silver-pipeline`
# 3. on **redémarre** la même requête avec le même checkpoint et on vérifie qu'elle reprend au bon offset ;
# 4. relancer `kafka-consumer-groups.sh --describe` : le LAG est revenu près de 0.

# %%
def silver_stats():
    df = spark.read.parquet(SILVER)
    n = df.count()
    n_keys = df.select("order_id", "status").distinct().count()
    return n, n_keys

def last_offsets(q):
    return json.loads(json.dumps(q.lastProgress["sources"][0]["endOffset"]))

time.sleep(30)                       # laisse le dernier micro-batch se terminer
end_before = last_offsets(q_silver)
last_batch_before = q_silver.lastProgress["batchId"]
q_silver.stop()
n_before, keys_before = silver_stats()
print(f"Arrêt après le batch {last_batch_before} | offsets de fin : {end_before}")
print(f"Silver avant arrêt : {n_before} lignes, {keys_before} couples (order_id, status) distincts")

# %%
print("Arrêt de 2 minutes : lancer maintenant kafka-consumer-groups.sh --describe dans un terminal")
time.sleep(120)

# %% [markdown]
# ### Contenu du checkpoint (`checkpoints/silver_orders_clean/offsets/`)
# Un fichier par micro-batch, écrit **avant** son traitement (write-ahead log) :
# version, métadonnées (watermark), puis les offsets de fin par partition Kafka.

# %%
jvm = sc._jvm
path = jvm.org.apache.hadoop.fs.Path(f"{CKPT}/silver_orders_clean/offsets")
fs = path.getFileSystem(sc._jsc.hadoopConfiguration())
files = sorted([s.getPath().getName() for s in fs.listStatus(path)], key=lambda x: int(x) if x.isdigit() else -1)
print("fichiers offsets :", files)
print(f"--- offsets/{files[-1]} ---")
print("\n".join(r.value for r in spark.read.text(f"{CKPT}/silver_orders_clean/offsets/{files[-1]}").collect()))

# %%
q_silver = start_silver()           # même définition, même checkpoint
time.sleep(75)
restart = [p for p in q_silver.recentProgress if p["numInputRows"] > 0]
first = restart[0]
start_after = first["sources"][0]["startOffset"]
print(f"Reprise au batch {first['batchId']} | offsets de départ : {start_after}")
print("Le départ de la reprise est-il égal à la fin avant l'arrêt ?",
      {k: int(v) for k, v in start_after[TOPIC].items()} == {k: int(v) for k, v in end_before[TOPIC].items()})
print("Lignes lues au premier batch de reprise (rattrapage des 2 min) :", first["numInputRows"])

# %%
time.sleep(40)
n_after, keys_after = silver_stats()
print(f"Silver avant : {n_before} lignes | après : {n_after} lignes (+{n_after - n_before})")
print(f"Doublons (order_id, status) dans la Silver : {n_after - keys_after}")

# %% [markdown]
# ### Fenêtres de session calculées en batch sur la Silver
# Même expression `session_window` : sur des données finies, toutes les sessions sont closes.

# %%
(spark.read.parquet(SILVER)
      .groupBy(F.session_window("event_time", "5 minutes").alias("s"), "courier_id")
      .agg(F.count("*").alias("n_events"), F.countDistinct("order_id").alias("n_orders"))
      .select("courier_id", F.col("s.start").alias("session_start"), F.col("s.end").alias("session_end"),
              F.round((F.col("s.end").cast("long") - F.col("s.start").cast("long")) / 60, 1).alias("duration_min"),
              "n_events", "n_orders")
      .orderBy(F.desc("duration_min"), "courier_id")
      .show(10, truncate=False))

# %% [markdown]
# ## 7. Captures pour le rapport
# - `DESCRIBE HISTORY` (sortie ci-dessus) ;
# - `kafka-consumer-groups.sh --describe --group p5-silver-pipeline` (terminal, pendant l'arrêt) ;
# - `docker compose exec mc mc ls --recursive local/lake/` : couches Bronze, Silver et Gold.

# %%
# Arrêt propre de toutes les requêtes (APRÈS les captures)
for q in spark.streams.active:
    q.stop()
monitor.close()
spark.stop()
