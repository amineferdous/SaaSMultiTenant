# %% [markdown]
# # Partie 2 — Traitement batch avec SparkCore (RDD)
#
# Données : `orders_history.jsonl` (50 000 événements) déposé dans `lake/bronze/history/`.
# ```bash
# python data/producer.py --mode file --n 50000 --out data/orders_history.jsonl
# docker compose exec mc mc cp /data/orders_history.jsonl local/lake/bronze/history/
# ```
# Le fichier contient volontairement ~2 % de doublons (même `order_id` + même `status`)
# et ~5 % d'événements en retard. Les doublons gonfleraient le chiffre d'affaires :
# on les supprime avant tout calcul (étape 1 bis).

# %%
import json
from operator import add

from spark_session import get_spark, LAKE, timed, save_timings, stages_of_last_job

spark = get_spark("P2-rdd-batch")
sc = spark.sparkContext
timings = {}
HISTORY = f"{LAKE}/bronze/history/orders_history.jsonl"

# %% [markdown]
# ## 1. Chargement en RDD et parsing JSON
# `textFile` et `map` sont des **transformations** (lazy) : rien n'est lu tant qu'aucune action n'est appelée.

# %%
def parse(line):
    """Parse une ligne JSON ; les lignes invalides sont ignorées (flatMap renvoie [])."""
    try:
        return [json.loads(line)]
    except (ValueError, TypeError):
        return []

raw = sc.textFile(HISTORY)                      # transformation
orders = raw.flatMap(parse)                     # transformation
print("Partitions :", raw.getNumPartitions())

with timed("rdd_count_raw", timings):
    n_raw = orders.count()                      # ACTION -> 1er job
print("Événements lus :", n_raw)
print(orders.first())                           # ACTION

# %% [markdown]
# ## 1 bis. Dédoublonnage sur (order_id, status)
# `reduceByKey(lambda a, b: a)` garde un seul événement par clé (provoque un shuffle).

# %%
orders_dedup = (orders
                .map(lambda o: ((o["order_id"], o["status"]), o))
                .reduceByKey(lambda a, b: a)
                .values())

# %% [markdown]
# ## 2. `filter` : uniquement les commandes DELIVERED
# Le RDD est mis en cache car il est réutilisé par les questions 3, 4 et 5.

# %%
delivered = orders_dedup.filter(lambda o: o.get("status") == "DELIVERED").cache()
with timed("rdd_count_delivered", timings):
    n_deliv = delivered.count()
print(f"Doublons supprimés : {n_raw - orders_dedup.count()} | commandes livrées : {n_deliv}")

# %% [markdown]
# ## 3. `map` + `reduceByKey` : chiffre d'affaires total par ville

# %%
ca_by_city = (delivered
              .map(lambda o: (o["city"], float(o["amount_mad"])))   # (ville, montant)
              .reduceByKey(add))                                     # somme par ville -> shuffle

sc.setJobGroup("ca_city", "CA par ville")
with timed("rdd_ca_by_city", timings):
    res_ca = sorted(ca_by_city.collect(), key=lambda kv: -kv[1])    # ACTION (tri côté Driver : 6 villes)
print(f"{'Ville':<12}{'CA (MAD)':>15}")
for city, ca in res_ca:
    print(f"{city:<12}{ca:>15,.2f}")
print("Jobs / stages :", stages_of_last_job(sc, "ca_city"))

# %% [markdown]
# ## 4. Panier moyen par ville en **un seul passage** (`aggregateByKey`)
# L'accumulateur est un couple (somme, nombre) :
# - `seqOp` combine un montant dans l'accumulateur **à l'intérieur d'une partition** (combine côté map, avant le shuffle) ;
# - `combOp` fusionne les accumulateurs de partitions différentes **après le shuffle**.

# %%
sum_count = (delivered
             .map(lambda o: (o["city"], float(o["amount_mad"])))
             .aggregateByKey((0.0, 0),
                             lambda acc, v: (acc[0] + v, acc[1] + 1),          # seqOp
                             lambda a, b: (a[0] + b[0], a[1] + b[1])))         # combOp

with timed("rdd_avg_basket", timings):
    res_avg = (sum_count
               .mapValues(lambda s: (round(s[0], 2), s[1], round(s[0] / s[1], 2)))
               .sortBy(lambda kv: -kv[1][0])
               .collect())
print(f"{'Ville':<12}{'CA (MAD)':>15}{'Livraisons':>12}{'Panier moyen':>14}")
for city, (ca, n, avg) in res_avg:
    print(f"{city:<12}{ca:>15,.2f}{n:>12}{avg:>14,.2f}")

# %% [markdown]
# ## 5. Top 5 des restaurants par nombre de commandes livrées (`takeOrdered`)
# `takeOrdered` évite un tri global : chaque partition garde ses 5 meilleurs, puis le Driver fusionne.

# %%
with timed("rdd_top5", timings):
    top5 = (delivered
            .map(lambda o: (o["restaurant_id"], 1))
            .reduceByKey(add)
            .takeOrdered(5, key=lambda kv: (-kv[1], kv[0])))
for rank, (rid, n) in enumerate(top5, 1):
    print(f"{rank}. {rid} : {n} livraisons")

# %% [markdown]
# ## 6. Lineage (`toDebugString`)
# Chaque niveau d'indentation `+-` correspond à une frontière de shuffle, donc à un nouveau stage.

# %%
print(ca_by_city.toDebugString().decode("utf-8"))

# %% [markdown]
# ### Transformations (lazy) vs actions utilisées
# | Opération | Type | Remarque |
# |---|---|---|
# | `textFile`, `flatMap`, `map`, `filter`, `values`, `mapValues` | transformation étroite | pas de shuffle, pipelinées dans un même stage |
# | `reduceByKey`, `aggregateByKey`, `sortBy` | transformation large | shuffle -> nouveau stage |
# | `cache` | marquage | matérialisé à la 1re action |
# | `count`, `first`, `collect`, `takeOrdered` | **action** | déclenche un job |

# %% [markdown]
# ## 7. Pour le rapport
# - Spark UI : http://localhost:4040 -> onglet **Jobs** -> job « CA par ville » -> **DAG Visualization** (capture) ;
# - noter le nombre de stages (les stages déjà calculés grâce au cache apparaissent « skipped ») ;
# - onglet **Stages** : colonnes *Shuffle Write* / *Shuffle Read* du `reduceByKey`.

# %%
# %% [markdown]
# ## Mesure de référence pour la comparaison RDD / DataFrame (Partie 3)
# Pipeline complet **sans cache** : lecture -> parsing -> dédoublonnage -> filtre -> CA par ville.
# Exécuté 3 fois ; on garde la médiane (la 1re exécution inclut le « chauffage » des executors).

# %%
import statistics, time

def rdd_pipeline():
    return (sc.textFile(HISTORY).flatMap(parse)
            .map(lambda o: ((o["order_id"], o["status"]), o)).reduceByKey(lambda a, b: a).values()
            .filter(lambda o: o.get("status") == "DELIVERED")
            .map(lambda o: (o["city"], float(o["amount_mad"]))).reduceByKey(add)
            .collect())

runs = []
for _ in range(3):
    t0 = time.perf_counter(); rdd_pipeline(); runs.append(time.perf_counter() - t0)
timings["rdd_pipeline_ca_median"] = round(statistics.median(runs), 3)
print("RDD pipeline CA par ville (s) :", [round(r, 3) for r in runs], "-> médiane", timings["rdd_pipeline_ca_median"])

# %%
save_timings("rdd", timings)

# %%
# À exécuter APRÈS les captures : la Spark UI (port 4040) disparaît avec la session.
spark.stop()
