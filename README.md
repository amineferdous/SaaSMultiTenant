# Plateforme Big Data SaaS multi-tenant — Parties 1 à 6

Écosystème Big Data 2 — EMSI 5ᵉ année — 2026-2027

Chaîne cible : `producer.py → Kafka (orders) → Spark → MinIO (Bronze → Silver → Gold)`.
Le Jalon 1 (Parties 1-3) couvre le déploiement du cluster et le traitement batch en RDD et en Spark SQL/DataFrames. Le Jalon 2 (Parties 4-6) couvre Structured Streaming depuis Kafka, le pipeline de production (Silver Parquet, Gold Delta Lake, reprise sur offsets) et l'analyse de graphes multi-tenant avec GraphFrames (PySpark) et GraphX (Scala).

## Versions

| Composant | Version | Image Docker |
|---|---|---|
| Apache Spark (Master, 2 Workers, Driver) | 3.5.0 (Hadoop 3.3.4, Scala 2.12) | `quay.io/jupyter/pyspark-notebook:spark-3.5.0` |
| Python / PySpark | 3.11 / 3.5.0 | même image (identique Driver/Executors) |
| Apache Kafka (KRaft, sans ZooKeeper) | 3.8.0 | `apache/kafka:3.8.0` |
| MinIO + client mc | 2025.7.23 / 2025.7.21 | `bitnamilegacy/minio`, `bitnamilegacy/minio-client` (les images `minio/*` ne sont plus publiées sur Docker Hub) |
| GraphFrames | io.graphframes:graphframes-spark3_2.12 0.9.3 (Maven Central) + graphframes-py 0.9.3 | `spark.jars.packages` + `pip install` dans le conteneur jupyter |
| GraphX / Scala | Spark 3.5.0 / Scala 2.12.18 (`spark-shell`) | même image |
| Delta Lake | delta-spark_2.12 3.2.0 | téléchargé par `spark.jars.packages` |
| Connecteur Kafka (Structured Streaming) | spark-sql-kafka-0-10_2.12 3.5.0 | téléchargé par `spark.jars.packages` |
| Client Kafka du producteur | kafka-python | `pip install` dans le conteneur jupyter |
| Connecteur S3A | hadoop-aws 3.3.4 + aws-java-sdk-bundle 1.12.262 | téléchargés par `spark.jars.packages` |

Ressources conseillées : 8 Go de RAM alloués à Docker (2 Workers × 2 cœurs × 2 Go).

## Arborescence

```
docker-compose.yml          Kafka, kafka-init, Spark Master + 2 Workers, MinIO, mc, Jupyter
data/
  producer.py               générateur d'événements orders (mode file | kafka), --seed pour la reproductibilité
  generate_restaurants.py   génère restaurants.json (200 restaurants)
  generate_graph.py         génère le graphe multi-tenant (data/graph/, --seed 7) et les anomalies injectées
  restaurants.json          référentiel statique (JSON Lines)
notebooks/
  spark_session.py          SparkSession commune (Master, S3A/MinIO, mesures de temps)
  01_cluster_setup.ipynb    Partie 1
  02_rdd_batch.ipynb        Partie 2 (RDD)
  03_sparksql_dataframes.ipynb  Partie 3 (DataFrame, SQL, UDF, Parquet, explain)
  04_structured_streaming.ipynb Partie 4 (Kafka → Structured Streaming, console, Bronze, watermark)
  05_production_pipeline.ipynb  Partie 5 (dédoublonnage, Silver, fenêtres, Delta Gold, reprise sur offsets)
  06_graph_analysis.ipynb       Partie 6 (GraphFrames : contrôles, motifs, degrés, anomalies, exports, visualisation)
  graphx/graphx_analysis.scala  Partie 6 (GraphX en Scala : degrés, composantes connexes, PageRank par tenant)
  graphx/run_graphx.sh          lancement du script GraphX avec spark-shell sur le cluster
  0x_*.py                   mêmes notebooks au format texte (diff Git lisible)
scripts/
  reference_results.py      résultats attendus calculés en Python pur (contrôle)
  py_to_ipynb.py            régénère les .ipynb depuis les .py
results/                    temps d'exécution mesurés (JSON) écrits par les notebooks
```

## Lancement

```bash
# 1. Démarrer l'environnement
docker compose up -d
docker compose ps                     # kafka (healthy), minio (healthy), spark-*, jupyter, mc : Up
docker compose logs kafka-init        # topic orders créé avec 3 partitions
docker compose logs mc                # bucket lake créé + reference/restaurants.json

# 2. Générer l'historique (50 000 événements) et le déposer dans la couche Bronze
python3 data/producer.py --mode file --n 50000 --out data/orders_history.jsonl
docker compose exec mc mc cp /data/orders_history.jsonl local/lake/bronze/history/

# 3. Ouvrir JupyterLab et exécuter les notebooks dans l'ordre 01 → 02 → 03
#    http://localhost:8888/?token=bigdata   (dossier work/notebooks)
```

> Si vous disposez du `producer.py` fourni par l'enseignant, utilisez-le à la place :
> le format des événements est identique. Avec le générateur de ce dépôt et `--seed 42`,
> les résultats sont reproductibles (voir `scripts/reference_results.py`).

## Partie 4 : streaming depuis Kafka

Une seule application Spark à la fois sur le cluster : arrêter la session des notebooks précédents
(`spark.stop()` ou *Kernel → Shut Down Kernel*) avant d'ouvrir le notebook 04.

```bash
# Terminal 1 : producteur Kafka, ~20 évt/s (à relancer après chaque recréation du conteneur jupyter)
docker compose exec jupyter pip install -q kafka-python
docker compose exec jupyter python work/data/producer.py --mode kafka --rate 20 --bootstrap kafka:9092
# Terminal 2 : sorties des sinks console (elles s'affichent dans la sortie du Driver, pas dans le notebook)
docker compose logs -f --since 1m jupyter
# Puis exécuter 04_structured_streaming.ipynb (cellule par cellule, la dernière arrête les requêtes)
docker compose exec mc mc ls --recursive local/lake/bronze/orders_raw/
```

Le connecteur `spark-sql-kafka-0-10_2.12:3.5.0` est téléchargé au premier lancement du notebook 04.

Partie 5 : même procédure (producteur lancé), puis `05_production_pipeline.ipynb` cellule par cellule.
Pendant l'arrêt de 2 minutes de la section 6 :

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group p5-silver-pipeline
```

## Partie 6 : graphes (GraphFrames et GraphX)

Kafka n'est pas nécessaire (`docker compose stop kafka`). Fermer les sessions Spark des autres notebooks.

```bash
python data/generate_graph.py --seed 7 --out data/graph
docker compose exec jupyter pip install -q graphframes-py==0.9.3
# puis exécuter 06_graph_analysis.ipynb : la section 4 lance elle-même le script GraphX.
# Lancement manuel de GraphX (Scala) :
docker compose exec jupyter bash work/notebooks/graphx/run_graphx.sh
```

Le notebook 06 limite sa session à 2 cœurs (`spark.cores.max=2`) : l'application GraphX
(`P6-graphx-scala`, 2 cœurs, Spark UI sur le port 4050 du conteneur) tourne en même temps sur le cluster.
Résultats : `lake/gold/graph_analysis/` (Parquet par `tenant_id`), `results/graph_metrics.json`
(métriques pour le tableau de bord) et `results/graph_subgraph_anomalies.png`.

## Interfaces

| Interface | URL |
|---|---|
| Spark Master UI (2 Workers ALIVE) | http://localhost:8080 |
| Spark Workers | http://localhost:8081, http://localhost:8082 |
| Spark UI de l'application (Jobs, Stages, DAG, SQL) | http://localhost:4040 (tant que la session est active) |
| Console MinIO (minioadmin / minioadmin) | http://localhost:9001 |
| JupyterLab | http://localhost:8888/?token=bigdata |

## Commandes de preuve (captures)

```bash
# Topic Kafka
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders
# Contenu du data lake
docker compose exec mc mc ls --recursive local/lake/
# Contrôle des résultats sans Spark
python3 scripts/reference_results.py data/orders_history.jsonl data/restaurants.json
```

## Dépannage

| Symptôme | Cause / solution |
|---|---|
| Le notebook reste bloqué sur `getOrCreate()` la 1re fois | téléchargement des JARs S3A (~300 Mo) : patienter |
| `Initial job has not accepted any resources` | Workers absents ou mémoire insuffisante : vérifier http://localhost:8080 et la RAM Docker |
| Executors qui n'arrivent pas à joindre le Driver | `spark.driver.host=jupyter` doit correspondre au hostname du conteneur jupyter |
| `NoSuchBucket` / `Path does not exist: s3a://lake/...` | relancer `docker compose up -d mc` puis l'étape 2 |
| `ClassNotFoundException S3AFileSystem` | versions hadoop-aws ≠ 3.3.4 : ne pas modifier `PACKAGES` |
| Image `quay.io/jupyter/pyspark-notebook:spark-3.5.0` introuvable | utiliser `jupyter/pyspark-notebook:spark-3.5.0` (Docker Hub) pour les 4 services Spark/Jupyter |

## Arrêt

```bash
docker compose down        # conserve les données MinIO (volume minio-data)
docker compose down -v     # supprime aussi le data lake
```
