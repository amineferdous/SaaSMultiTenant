# %% [markdown]
# # Partie 3 — Spark SQL et DataFrames
#
# Même analyse que la Partie 2 avec l'API structurée, puis enrichissement (jointure restaurants),
# UDF vs fonction native, écriture Parquet partitionnée dans la couche Silver et lecture des plans Catalyst.

# %%
import statistics
import time

from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType, TimestampType)

from spark_session import get_spark, LAKE, timed, save_timings, load_timings

spark = get_spark("P3-sparksql-dataframes")
sc = spark.sparkContext
timings = {}
HISTORY = f"{LAKE}/bronze/history/orders_history.jsonl"
RESTAURANTS = f"{LAKE}/reference/restaurants.json"

# %% [markdown]
# ## 1. Lecture avec schéma explicite (`StructType`, sans inférence)
# Sans schéma, Spark ferait une passe complète sur les données pour inférer les types :
# le schéma explicite évite cette lecture supplémentaire et fixe les types (ex. `event_time` en Timestamp).
# Ce schéma sera réutilisé tel quel par `from_json` en Partie 4.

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

restaurants_schema = StructType([
    StructField("restaurant_id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("category", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])

orders = (spark.read.schema(orders_schema)
          .option("mode", "DROPMALFORMED")
          .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss[.SSS]XXX")
          .json(HISTORY))
restaurants = spark.read.schema(restaurants_schema).json(RESTAURANTS)

orders.printSchema()
print("orders :", orders.count(), "| restaurants :", restaurants.count())

# %% [markdown]
# ### Nettoyage
# Dédoublonnage sur (order_id, status) — comme en Partie 2 — et suppression des lignes incomplètes.

# %%
clean = (orders
         .dropDuplicates(["order_id", "status"])
         .filter(F.col("order_id").isNotNull() & F.col("city").isNotNull()
                 & F.col("amount_mad").isNotNull() & F.col("event_time").isNotNull()))
delivered = clean.filter(F.col("status") == "DELIVERED")
print("après nettoyage :", clean.count(), "| livrées :", delivered.count())

# %% [markdown]
# ## 2. CA par ville — API DataFrame puis SQL

# %%
ca_df = (delivered.groupBy("city")
         .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
              F.count("*").alias("nb_livraisons"),
              F.round(F.avg("amount_mad"), 2).alias("panier_moyen"))
         .orderBy(F.desc("ca_mad")))
ca_df.show()

# %%
delivered.createOrReplaceTempView("orders_delivered")
ca_sql = spark.sql("""
    SELECT city,
           ROUND(SUM(amount_mad), 2) AS ca_mad,
           COUNT(*)                  AS nb_livraisons,
           ROUND(AVG(amount_mad), 2) AS panier_moyen
    FROM orders_delivered
    GROUP BY city
    ORDER BY ca_mad DESC
""")
ca_sql.show()

# Les deux écritures passent par Catalyst et produisent le même plan physique
# (seuls les identifiants internes #xx des colonnes diffèrent) :
ca_df.explain()
ca_sql.explain()

# %% [markdown]
# ## 3. Jointure avec le référentiel restaurants : CA par catégorie et par ville

# %%
resto_dim = restaurants.select("restaurant_id", F.col("name").alias("restaurant_name"), "category")
enriched = delivered.join(resto_dim, on="restaurant_id", how="inner")

ca_cat_city = (enriched.groupBy("city", "category")
               .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
                    F.count("*").alias("nb_livraisons"))
               .orderBy("city", F.desc("ca_mad")))
ca_cat_city.show(50, truncate=False)

# Vue pivot (ville x catégorie) plus lisible pour le rapport
(enriched.groupBy("city").pivot("category").agg(F.round(F.sum("amount_mad"), 0))
 .orderBy("city").show(truncate=False))

# %% [markdown]
# ## 4. UDF `distance_band` vs version native `when/otherwise`

# %%
@F.udf(returnType=StringType())
def distance_band_udf(d):
    if d is None:
        return None
    if d < 2:
        return "court"
    if d <= 5:
        return "moyen"
    return "long"

def distance_band_native(col):
    return (F.when(col < 2, "court")
             .when(col <= 5, "moyen")
             .when(col > 5, "long"))          # null reste null, comme l'UDF

with_udf = clean.withColumn("distance_band", distance_band_udf("distance_km"))
with_native = clean.withColumn("distance_band", distance_band_native(F.col("distance_km")))

with_udf.groupBy("distance_band").count().orderBy("distance_band").show()
with_native.groupBy("distance_band").count().orderBy("distance_band").show()

# %% [markdown]
# ### Mesure de performance
# Le format `noop` force le calcul complet de toutes les lignes sans rien écrire : on mesure
# uniquement le coût de la transformation. 3 exécutions, médiane.

# %%
def bench(df, label, runs=3):
    t = []
    for _ in range(runs):
        t0 = time.perf_counter()
        df.write.format("noop").mode("overwrite").save()
        t.append(time.perf_counter() - t0)
    timings[label] = round(statistics.median(t), 3)
    print(f"{label:<22} {[round(x, 3) for x in t]} -> médiane {timings[label]} s")

clean.cache().count()      # on isole le coût de distance_band de celui de la lecture S3
bench(with_udf, "udf_distance_band")
bench(with_native, "native_distance_band")

# %% [markdown]
# Le plan de la version UDF contient un opérateur **`BatchEvalPython`** : les lignes sont sérialisées
# de la JVM vers un processus Python, évaluées une par une, puis renvoyées à la JVM.
# La version native reste dans un **`Project`** avec `CASE WHEN` compilé par Tungsten (*whole-stage codegen*).

# %%
with_udf.explain()
with_native.explain()

# %% [markdown]
# ## 5. Écriture Parquet partitionnée par `city` (couche Silver)
# Résultat nettoyé et enrichi : toutes les commandes dédoublonnées + catégorie + distance_band + date.

# %%
silver = (clean
          .join(resto_dim, on="restaurant_id", how="left")
          .withColumn("distance_band", distance_band_native(F.col("distance_km")))
          .withColumn("event_date", F.to_date("event_time")))

with timed("write_silver_parquet", timings):
    (silver.write.mode("overwrite")
     .partitionBy("city")
     .parquet(f"{LAKE}/silver/orders_history/"))

back = spark.read.parquet(f"{LAKE}/silver/orders_history/")
print("Lignes relues :", back.count())
back.groupBy("city").count().orderBy("city").show()
# Partition pruning : seul le dossier city=Rabat est lu (voir PartitionFilters dans le plan)
back.filter(F.col("city") == "Rabat").explain()

# %% [markdown]
# Vérification côté MinIO (terminal) :
# ```bash
# docker compose exec mc mc ls --recursive local/lake/silver/orders_history/
# ```

# %% [markdown]
# ## 6. `explain(True)` sur la jointure
# - **Parsed Logical Plan** : arbre brut issu de l'API ;
# - **Analyzed Logical Plan** : colonnes et types résolus via le catalogue ;
# - **Optimized Logical Plan** : règles Catalyst (predicate pushdown du `status = DELIVERED`, column pruning, `isnotnull` ajoutés sur la clé de jointure) ;
# - **Physical Plan** : stratégie de jointure choisie.
#
# Le référentiel restaurants (200 lignes, quelques Ko) est sous `spark.sql.autoBroadcastJoinThreshold`
# (10 Mo par défaut) → **BroadcastHashJoin** attendu.

# %%
ca_cat_city.explain(True)

# %% [markdown]
# ### Contre-expérience : broadcast désactivé → SortMergeJoin
# Spark doit alors trier et échanger (shuffle) les **deux** côtés de la jointure sur `restaurant_id`.

# %%
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
spark.conf.set("spark.sql.adaptive.enabled", "false")   # sinon AQE peut reconvertir en broadcast à l'exécution
ca_cat_city_smj = (delivered.join(resto_dim, "restaurant_id")
                   .groupBy("city", "category").agg(F.sum("amount_mad").alias("ca_mad")))
ca_cat_city_smj.explain()
with timed("join_sortmerge", timings):
    ca_cat_city_smj.write.format("noop").mode("overwrite").save()

spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10 * 1024 * 1024)
spark.conf.set("spark.sql.adaptive.enabled", "true")
with timed("join_broadcast", timings):
    ca_cat_city.write.format("noop").mode("overwrite").save()

# %% [markdown]
# ## 7. Comparaison des temps RDD (Partie 2) vs DataFrame (Partie 3)
# Même pipeline, sans cache : lecture → parsing → dédoublonnage → filtre DELIVERED → CA par ville.

# %%
clean.unpersist()

def df_pipeline():
    return (spark.read.schema(orders_schema).json(HISTORY)
            .dropDuplicates(["order_id", "status"])
            .filter(F.col("status") == "DELIVERED")
            .groupBy("city").agg(F.sum("amount_mad"))
            .collect())

runs = []
for _ in range(3):
    t0 = time.perf_counter(); df_pipeline(); runs.append(time.perf_counter() - t0)
timings["df_pipeline_ca_median"] = round(statistics.median(runs), 3)

rdd_t = load_timings("rdd").get("rdd_pipeline_ca_median")
print(f"RDD       : {rdd_t} s (médiane, Partie 2)")
print(f"DataFrame : {timings['df_pipeline_ca_median']} s (médiane)")
if rdd_t:
    print(f"Gain DataFrame : x{rdd_t / timings['df_pipeline_ca_median']:.2f}")

# %%
save_timings("dataframe", timings)
print(timings)

# %%
# À exécuter APRÈS les captures Spark UI (onglet SQL / DataFrame : plans et DAG des requêtes)
spark.stop()
