#!/usr/bin/env bash
# Partie 6 - lance graphx/GraphAnalysis.scala dans spark-shell, sur le cluster, avec S3A (MinIO).
# Depuis l'hôte (PowerShell ou Git Bash : chemin relatif, donc pas besoin de MSYS_NO_PATHCONV) :
#   docker exec -it jupyter bash graphx/run_graphx.sh
# Ici --packages fonctionne (contrairement à spark.jars.packages dans le code d'un script
# lancé par spark-submit) : c'est spark-shell lui-même qui télécharge les jars au démarrage.
set -euo pipefail
export LANG=C.UTF-8 LC_ALL=C.UTF-8      # accents corrects dans le script Scala et la console

exec spark-shell \
  --master spark://spark-master:7077 \
  --name pedali-p6-graphx \
  --conf spark.driver.host=jupyter \
  --driver-java-options "-Dfile.encoding=UTF-8 -Dstdout.encoding=UTF-8" \
  --conf spark.cores.max=4 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key="${MINIO_ROOT_USER:-minioadmin}" \
  --conf spark.hadoop.fs.s3a.secret.key="${MINIO_ROOT_PASSWORD:-minioadmin}" \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  -i /opt/pedali/graphx/GraphAnalysis.scala
