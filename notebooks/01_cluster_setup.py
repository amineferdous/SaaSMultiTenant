# %% [markdown]
# # Partie 1 — Mise en place du cluster et positionnement
#
# **Objectif** : vérifier que le Driver (ce notebook) est connecté au Spark Master standalone,
# que les 2 Workers fournissent des Executors, et que MinIO (bucket `lake`) est accessible via S3A.
#
# Prérequis : `docker compose up -d` (voir README). Le premier lancement télécharge les JARs
# `hadoop-aws` et `aws-java-sdk-bundle` (≈ 300 Mo, une seule fois).

# %%
from spark_session import get_spark, LAKE

spark = get_spark("P1-cluster-setup")
sc = spark.sparkContext

# %% [markdown]
# ## 1. Informations de la SparkSession (capture demandée)

# %%
print("Version de Spark      :", spark.version)
print("Master                :", sc.master)
print("appName               :", sc.appName)
print("applicationId         :", sc.applicationId)
print("defaultParallelism    :", sc.defaultParallelism)
print("Spark UI (Driver)     :", sc.uiWebUrl, "-> depuis l'hôte : http://localhost:4040")

# %% [markdown]
# ## 2. Executors réellement enregistrés auprès du Driver
# `getExecutorMemoryStatus` contient le Driver + un bloc par Executor.

# %%
status = sc._jsc.sc().getExecutorMemoryStatus()
print("BlockManagers (driver + executors) :", status.keys().mkString(", "))
print("Nombre d'executors :", status.size() - 1)

# %% [markdown]
# ## 3. Test de calcul distribué : quel Executor traite quelle partition ?

# %%
import socket

def where(idx, it):
    yield (idx, socket.gethostname(), sum(1 for _ in it))

rdd = sc.parallelize(range(1_000_000), sc.defaultParallelism)
for part, host, n in rdd.mapPartitionsWithIndex(where).collect():
    print(f"partition {part} -> {host} ({n} éléments)")

# %% [markdown]
# ## 4. Test d'accès à MinIO (bucket `lake`) via S3A

# %%
test = spark.createDataFrame([(1, "ok")], ["id", "status"])
test.write.mode("overwrite").json(f"{LAKE}/_healthcheck")
spark.read.json(f"{LAKE}/_healthcheck").show()
spark.read.json(f"{LAKE}/reference/restaurants.json").show(3, truncate=False)

# %% [markdown]
# ## 5. Captures à faire pour le rapport
# - http://localhost:8080 : Spark Master UI avec **2 Workers ALIVE** et l'application `P1-cluster-setup` en cours ;
# - http://localhost:9001 (minioadmin / minioadmin) : bucket **lake** ;
# - terminal : `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders` (3 partitions).

# %%
spark.stop()
