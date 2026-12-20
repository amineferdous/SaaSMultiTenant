# %% [markdown]
# # Partie 6 — Analyse de graphes avec GraphFrames et GraphX
#
# Graphe **utilisateurs → rôles → ressources** d'un SaaS multi-tenant (3 entreprises clientes) :
# GraphFrames (PySpark, DataFrames) pour les contrôles, motifs et degrés ; GraphX (Scala, RDD)
# pour les degrés, composantes connexes et PageRank ; comparaison, règles d'anomalie, exports Gold.
#
# **Prérequis** (une fois, terminal PowerShell) :
# ```
# python data/generate_graph.py --seed 7 --out data/graph
# docker compose exec jupyter pip install -q graphframes-py==0.9.3
# ```
# Kafka n'est pas utilisé. Fermer les sessions Spark des autres notebooks.
# Ce notebook ne prend que **2 cœurs** (`spark.cores.max=2`) : les 2 autres servent à l'application
# GraphX lancée en section 4, qui tourne donc en même temps sur le cluster.

# %%
import json
import os
import subprocess
import time

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from spark_session import get_spark, LAKE, GRAPHFRAMES_PACKAGE, save_timings, load_timings

spark = get_spark("P6-graphframes", extra_packages=GRAPHFRAMES_PACKAGE,
                  extra_conf={"spark.cores.max": "2"})
sc = spark.sparkContext
spark.conf.set("spark.sql.shuffle.partitions", "4")
from graphframes import GraphFrame

GRAPH_DIR = "/home/jovyan/work/data/graph"
SILVER_G = f"{LAKE}/silver/graph"
GOLD_G = f"{LAKE}/gold/graph_analysis"
RESULTS = "/home/jovyan/work/results"
timings = {}
print(spark.version, sc.master, sc.appName)

# %% [markdown]
# ## 1. Données : sommets et arêtes
# **Sommets** : `id`, `tenant_id`, `type` (user | role | resource), `name`, `attribute`
# (département, nom du tenant ou sensibilité). **Arêtes** : `src`, `dst`, `relationship`
# (HAS_ROLE, CAN_ACCESS, ACCESSED), `tenant_id`, `weight` (nombre d'accès pour ACCESSED).
# Les identifiants sont préfixés par le tenant (`T01:user:0007`) : aucune collision possible
# entre entreprises clientes. Les tables sont écrites en Parquet (Silver), partitionnées par
# tenant : GraphX relira **exactement les mêmes tables**.

# %%
v_schema = StructType([StructField(c, StringType(), False) for c in
                       ["id", "tenant_id", "type", "name", "attribute"]])
e_schema = StructType([StructField("src", StringType(), False), StructField("dst", StringType(), False),
                       StructField("relationship", StringType(), False),
                       StructField("tenant_id", StringType(), False), StructField("weight", IntegerType(), True)])

def read_jsonl(name):
    with open(os.path.join(GRAPH_DIR, name), encoding="utf-8") as f:
        return [json.loads(l) for l in f if l.strip()]

spark.createDataFrame(read_jsonl("vertices.jsonl"), v_schema) \
     .write.mode("overwrite").partitionBy("tenant_id").parquet(f"{SILVER_G}/vertices")
spark.createDataFrame(read_jsonl("edges.jsonl"), e_schema) \
     .write.mode("overwrite").partitionBy("tenant_id").parquet(f"{SILVER_G}/edges")
injected = json.load(open(os.path.join(GRAPH_DIR, "injected_anomalies.json"), encoding="utf-8"))

vertices = spark.read.parquet(f"{SILVER_G}/vertices").cache()
edges = spark.read.parquet(f"{SILVER_G}/edges").cache()
vertices.printSchema(); edges.printSchema()

# %% [markdown]
# ## 2. GraphFrame et contrôles par tenant

# %%
g = GraphFrame(vertices, edges)
print("sommets :", g.vertices.count(), "| arêtes :", g.edges.count())
g.vertices.groupBy("tenant_id").pivot("type", ["user", "role", "resource"]).count() \
          .orderBy("tenant_id").show()
g.edges.groupBy("tenant_id").pivot("relationship", ["HAS_ROLE", "CAN_ACCESS", "ACCESSED"]).count() \
       .orderBy("tenant_id").show()

# %% [markdown]
# ### Identifiants et isolation des tenants
# 1. chaque `id` est unique et son préfixe correspond à son `tenant_id` ;
# 2. une arête est **inter-tenant** si sa source et sa destination appartiennent à deux tenants
#    différents : dans un SaaS multi-tenant, aucune relation de ce type n'est autorisée.

# %%
n_ids = vertices.count(); n_distinct = vertices.select("id").distinct().count()
bad_prefix = vertices.filter(F.split("id", ":")[0] != F.col("tenant_id")).count()
print(f"identifiants : {n_ids} sommets, {n_distinct} distincts | préfixe incohérent : {bad_prefix}")

vt = vertices.select("id", "tenant_id", "type")
edges_t = (edges.alias("e")
           .join(vt.alias("s"), F.col("e.src") == F.col("s.id"))
           .join(vt.alias("d"), F.col("e.dst") == F.col("d.id"))
           .select("e.src", "e.dst", "e.relationship", "e.weight",
                   F.col("s.tenant_id").alias("src_tenant"), F.col("s.type").alias("src_type"),
                   F.col("d.tenant_id").alias("dst_tenant"), F.col("d.type").alias("dst_type")))
cross = edges_t.filter(F.col("src_tenant") != F.col("dst_tenant"))
print("arêtes inter-tenant :", cross.count())
cross.show(truncate=False)

# %% [markdown]
# ## 3. Motifs et degrés avec GraphFrames
# ### Chaînes utilisateur → rôle → ressource (`find`)

# %%
t0 = time.perf_counter()
chains = (g.find("(u)-[h]->(r); (r)-[c]->(x)")
          .filter((F.col("h.relationship") == "HAS_ROLE") & (F.col("c.relationship") == "CAN_ACCESS"))
          .select(F.col("u.tenant_id").alias("tenant_id"), F.col("u.id").alias("user"),
                  F.col("r.name").alias("role"), F.col("x.id").alias("resource"),
                  (F.col("u.tenant_id") == F.col("x.tenant_id")).alias("same_tenant"))).cache()
n_chains = chains.count()
timings["graphframes_motif_chains"] = round(time.perf_counter() - t0, 3)
print(f"{n_chains} chaînes user -> role -> resource ({timings['graphframes_motif_chains']} s)")
chains.groupBy("tenant_id").agg(F.count("*").alias("chains"),
                                F.countDistinct("user", "resource").alias("user_resource_pairs"),
                                F.sum(F.when(~F.col("same_tenant"), 1).otherwise(0)).alias("cross_tenant_chains")) \
      .orderBy("tenant_id").show()
chains.filter(F.col("tenant_id") == "T03").orderBy("user", "role", "resource").show(5, truncate=False)

# %% [markdown]
# ### Degrés : `inDegrees`, `outDegrees`
# - nombre de rôles d'un utilisateur = degré sortant dans le sous-graphe HAS_ROLE ;
# - nombre d'utilisateurs distincts ayant accédé à une ressource = degré entrant dans le sous-graphe ACCESSED.

# %%
t0 = time.perf_counter()
gf_in, gf_out = g.inDegrees, g.outDegrees
gf_degrees = (vertices.select("id", "tenant_id", "type")
              .join(gf_in, "id", "left").join(gf_out, "id", "left").na.fill(0)
              .withColumn("degree", F.col("inDegree") + F.col("outDegree"))).cache()
gf_degrees.count()
timings["graphframes_degrees"] = round(time.perf_counter() - t0, 3)

roles_per_user = (g.filterEdges("relationship = 'HAS_ROLE'").outDegrees
                  .withColumnRenamed("outDegree", "n_roles"))
users_per_resource = (g.filterEdges("relationship = 'ACCESSED'").inDegrees
                      .withColumnRenamed("inDegree", "n_users"))
print("Utilisateurs cumulant le plus de rôles :")
roles_per_user.orderBy(F.desc("n_roles"), "id").show(5, truncate=False)
print("Ressources accédées par le plus d'utilisateurs :")
users_per_resource.orderBy(F.desc("n_users"), "id").show(5, truncate=False)

# %% [markdown]
# ## 4. GraphX (Scala) : degrés, composantes connexes et PageRank par tenant
# Le script `graphx/graphx_analysis.scala` est lancé par `spark-shell` sur le **même cluster**,
# comme une seconde application (2 cœurs). Commande équivalente dans un terminal :
# `docker compose exec jupyter bash work/notebooks/graphx/run_graphx.sh`
# Chaque sommet reçoit un `VertexId` (Long) unique = rang de son identifiant trié ; un graphe
# `Graph(verticesRDD, edgesRDD)` est construit **par tenant**, avec les seules arêtes intra-tenant.

# %%
t0 = time.perf_counter()
proc = subprocess.run(["bash", "/home/jovyan/work/notebooks/graphx/run_graphx.sh"],
                      capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=1200)
timings["graphx_total_wall"] = round(time.perf_counter() - t0, 3)
keep = ("=====", "Top 5", "Composantes", "Arêtes inter", "Temps GraphX", "Exports", "error", "Exception")
print("\n".join(l for l in proc.stdout.splitlines() if l.startswith(keep) or "error" in l.lower()))
if proc.returncode != 0:
    print(proc.stderr[-3000:])

# %% [markdown]
# ## 5. Comparaison GraphX / GraphFrames sur le même sous-graphe
# Sous-graphe comparé : graphe **intra-tenant** (arêtes inter-tenant exclues, comme dans GraphX).

# %%
intra = edges_t.filter(F.col("src_tenant") == F.col("dst_tenant")).select("src", "dst", "relationship")
g_intra = GraphFrame(vertices, intra)
gf_intra = (vertices.select("id", "tenant_id").join(g_intra.inDegrees, "id", "left")
            .join(g_intra.outDegrees, "id", "left").na.fill(0))
gx = spark.read.parquet(f"{GOLD_G}/graphx_degrees").select("id", "in_degree", "out_degree", "degree")
cmp = gf_intra.join(gx, "id", "full_outer")
mismatch = cmp.filter((F.col("inDegree") != F.col("in_degree")) | (F.col("outDegree") != F.col("out_degree"))
                      | F.col("in_degree").isNull() | F.col("inDegree").isNull())
print(f"sommets comparés : {cmp.count()} | degrés différents : {mismatch.count()}")
cmp.orderBy(F.desc("degree")).show(5, truncate=False)

# Sur le graphe complet (GraphFrames), les arêtes inter-tenant modifient les degrés de quelques sommets
full_vs_intra = (gf_degrees.select("id", F.col("degree").alias("degree_full"))
                 .join(gf_intra.select("id", (F.col("inDegree") + F.col("outDegree")).alias("degree_intra")), "id")
                 .filter(F.col("degree_full") != F.col("degree_intra")))
print("sommets dont le degré change à cause des liens inter-tenant :")
full_vs_intra.show(truncate=False)

gx_t = load_timings("graphx")
print("GraphFrames degrés (graphe complet) :", timings["graphframes_degrees"], "s")
print("GraphX degrés par tenant :", {k: v for k, v in gx_t.items() if "degrees" in k})
print("GraphX PageRank / composantes :", {k: v for k, v in gx_t.items() if "degrees" not in k})

# %% [markdown]
# ### Centralité (PageRank GraphX) : un indicateur de structure
# Une ressource au PageRank élevé est atteinte par de nombreux chemins (beaucoup de rôles et
# d'accès) : elle est **structurellement centrale**, ce qui justifie une surveillance renforcée,
# mais ne prouve aucun accès frauduleux.

# %%
pr = spark.read.parquet(f"{GOLD_G}/graphx_pagerank").join(vertices.select("id", "type", "name"), "id")
pr.filter(F.col("type") == "resource").orderBy(F.desc("pagerank")).show(6, truncate=False)
spark.read.parquet(f"{GOLD_G}/graphx_components").groupBy("tenant_id") \
     .agg(F.countDistinct("component").alias("components")).orderBy("tenant_id").show()

# %% [markdown]
# ## 6. Détection de structures inhabituelles : règles et seuils explicites
# | Règle | Définition | Seuil |
# |---|---|---|
# | R1 cumul de rôles | nombre de rôles d'un utilisateur | ≥ 4 (les utilisateurs normaux en ont 1 ou 2) |
# | R2 ressource très accédée | part des utilisateurs du tenant ayant accédé à la ressource | > 50 % |
# | R3 lien inter-tenant | arête entre deux tenants différents | toute arête |
# | R4 accès hors droits | arête ACCESSED sans chaîne HAS_ROLE → CAN_ACCESS correspondante | tout accès |

# %%
users_per_tenant = vertices.filter("type = 'user'").groupBy("tenant_id").agg(F.count("*").alias("tenant_users"))

r1 = (roles_per_user.join(vt, "id").filter(F.col("n_roles") >= 4)
      .select("tenant_id", F.lit("R1_cumul_roles").alias("rule"), F.col("id").alias("entity_id"),
              F.col("n_roles").cast("double").alias("value"), F.lit(4.0).alias("threshold"),
              F.concat(F.lit("utilisateur avec "), F.col("n_roles"), F.lit(" rôles")).alias("motivation")))
r2 = (users_per_resource.join(vt, "id").join(users_per_tenant, "tenant_id")
      .withColumn("share", F.round(F.col("n_users") / F.col("tenant_users"), 3)).filter(F.col("share") > 0.5)
      .select("tenant_id", F.lit("R2_ressource_tres_accedee").alias("rule"), F.col("id").alias("entity_id"),
              F.col("share").alias("value"), F.lit(0.5).alias("threshold"),
              F.concat(F.round(100 * F.col("share"), 1), F.lit(" % des utilisateurs du tenant y ont accédé")).alias("motivation")))
r3 = cross.select(F.col("src_tenant").alias("tenant_id"), F.lit("R3_lien_inter_tenant").alias("rule"),
                  F.concat_ws("->", "src", "dst").alias("entity_id"), F.lit(1.0).alias("value"),
                  F.lit(0.0).alias("threshold"),
                  F.concat(F.col("relationship"), F.lit(" de "), F.col("src_tenant"), F.lit(" vers "),
                           F.col("dst_tenant")).alias("motivation"))
allowed = chains.select("user", "resource").distinct()
r4 = (edges_t.filter("relationship = 'ACCESSED'")
      .join(allowed, (F.col("src") == F.col("user")) & (F.col("dst") == F.col("resource")), "left_anti")
      .select(F.col("src_tenant").alias("tenant_id"), F.lit("R4_acces_hors_droits").alias("rule"),
              F.concat_ws("->", "src", "dst").alias("entity_id"), F.col("weight").cast("double").alias("value"),
              F.lit(0.0).alias("threshold"),
              F.lit("accès observé sans rôle autorisant la ressource").alias("motivation")))
anomalies = r1.unionByName(r2).unionByName(r3).unionByName(r4).cache()
anomalies.orderBy("rule", "tenant_id", "entity_id").show(truncate=False)

# %% [markdown]
# ### Pertinence des règles : comparaison avec les anomalies injectées par le générateur

# %%
detected = {(r["rule"], r["entity_id"]) for r in anomalies.select("rule", "entity_id").collect()}
truth = {(a["rule"], a["entity_id"]) for a in injected}
tp = detected & truth
print(f"injectées : {len(truth)} | détectées : {len(detected)} | vrais positifs : {len(tp)}")
print("non détectées :", sorted(truth - detected))
print("détectées en plus :", sorted(detected - truth))

# %% [markdown]
# ## 7. Restitution : exports Gold par tenant, visualisation, métriques pour le tableau de bord

# %%
tenant_metrics = (vertices.groupBy("tenant_id").pivot("type", ["user", "role", "resource"]).count()
                  .join(edges_t.filter(F.col("src_tenant") == F.col("dst_tenant"))
                        .groupBy(F.col("src_tenant").alias("tenant_id")).agg(F.count("*").alias("intra_edges")), "tenant_id")
                  .join(chains.groupBy("tenant_id").agg(F.count("*").alias("role_chains")), "tenant_id")
                  .join(anomalies.groupBy("tenant_id").agg(F.count("*").alias("anomalies")), "tenant_id", "left")
                  .na.fill(0))
exports = {"tenant_metrics": tenant_metrics,
           "graphframes_degrees": gf_degrees,
           "motif_user_role_resource": chains,
           "anomalies": anomalies}
for name, df in exports.items():
    df.write.mode("overwrite").partitionBy("tenant_id").parquet(f"{GOLD_G}/{name}")
    print("écrit :", f"{GOLD_G}/{name}")
tenant_metrics.orderBy("tenant_id").show()

# %%
dashboard = {
    "tenants": [r.asDict() for r in tenant_metrics.orderBy("tenant_id").collect()],
    "top_roles_per_user": [r.asDict() for r in roles_per_user.orderBy(F.desc("n_roles")).limit(5).collect()],
    "top_resources": [r.asDict() for r in users_per_resource.orderBy(F.desc("n_users")).limit(5).collect()],
    "anomalies": [r.asDict() for r in anomalies.orderBy("rule").collect()],
}
with open(os.path.join(RESULTS, "graph_metrics.json"), "w", encoding="utf-8") as f:
    json.dump(dashboard, f, ensure_ascii=False, indent=1)
save_timings("graph", timings)

# %% [markdown]
# ### Visualisation d'un sous-graphe
# Sous-graphe autour de trois utilisateurs concernés par des anomalies (T01:user:0007, T02:user:0003,
# T03:user:0012) : leurs rôles et les ressources auxquelles ils ont accédé ; liens inter-tenant en rouge.

# %%
import matplotlib.pyplot as plt
import networkx as nx

focus = ["T01:user:0007", "T02:user:0003", "T03:user:0012"]
titles = {"T01:user:0007": "R1 : cumul de 6 rôles", "T02:user:0003": "R3/R4 : accès à une ressource de T01",
          "T03:user:0012": "R3 : rôle admin de T01"}
sub_e = edges_t.filter(F.col("src").isin(focus)).collect()   # HAS_ROLE et ACCESSED de ces utilisateurs
colors = {"user": "#4C78A8", "role": "#F58518", "resource": "#54A24B"}
short = lambda n: n.replace(":user:", ":u").replace(":role:", ":").replace(":res:", ":r")
fig, axes = plt.subplots(1, 3, figsize=(18, 6.5))
for ax, u in zip(axes, focus):
    G = nx.DiGraph()
    for e in (x for x in sub_e if x["src"] == u):
        G.add_node(e["src"], type=e["src_type"]); G.add_node(e["dst"], type=e["dst_type"])
        G.add_edge(e["src"], e["dst"], cross=e["src_tenant"] != e["dst_tenant"])
    others = [n for n in G.nodes if n != u]
    pos = nx.shell_layout(G, nlist=[[u], sorted(others, key=lambda n: (G.nodes[n]["type"], n))])
    nx.draw_networkx_nodes(G, pos, ax=ax, node_color=[colors[G.nodes[n]["type"]] for n in G.nodes],
                           node_size=[700 if n == u else 330 for n in G.nodes])
    for cross, col, w in [(False, "#9a9a9a", 1.0), (True, "red", 2.8)]:
        nx.draw_networkx_edges(G, pos, ax=ax, edgelist=[(a, b) for a, b, d in G.edges(data=True) if d["cross"] == cross],
                               edge_color=col, width=w, arrows=True, arrowsize=12)
    nx.draw_networkx_labels(G, pos, ax=ax, labels={n: short(n) for n in G.nodes}, font_size=7)
    ax.set_title(f"{u}\n{titles[u]}", fontsize=11); ax.axis("off")
fig.suptitle("Sous-graphes autour des anomalies — bleu : utilisateur, orange : rôle, vert : ressource, "
             "rouge : lien inter-tenant", fontsize=12)
plt.tight_layout()
plt.savefig(os.path.join(RESULTS, "graph_subgraph_anomalies.png"), dpi=130)
plt.show()

# %%
spark.stop()
