#!/bin/bash
# Lance l'analyse GraphX (Scala) sur le cluster standalone, depuis le conteneur jupyter :
#   docker compose exec jupyter bash work/notebooks/graphx/run_graphx.sh
# spark.cores.max=2 : l'application GraphX peut tourner pendant que le notebook 06 (2 cœurs) reste ouvert.
HERE="$(cd "$(dirname "$0")" && pwd)"
exec /usr/local/spark/bin/spark-shell \
  --master "${SPARK_MASTER:-spark://spark-master:7077}" \
  --name P6-graphx-scala \
  --conf spark.driver.host=jupyter \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.cores.max=2 \
  --conf spark.executor.cores=2 \
  --conf spark.executor.memory=1g \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.ui.showConsoleProgress=false \
  --conf spark.ui.port=4050 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minioadmin \
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider \
  -i "$HERE/graphx_analysis.scala"
