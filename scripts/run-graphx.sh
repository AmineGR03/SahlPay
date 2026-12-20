#!/bin/bash
# Lance l'analyse GraphX (Scala) dans le conteneur spark-master.
#
# GraphX n'a pas d'API Python : le code est en Scala et s'execute via
# spark-shell, qui fournit deja un SparkContext et une SparkSession.
# Le script se termine par System.exit(0), donc le shell rend la main.
set -euo pipefail

CONTENEUR="${CONTENEUR:-sahlpay-spark-master}"
SCRIPT="${1:-/opt/sahlpay/scala/partie6_graphx.scala}"

echo "[graphx] execution de ${SCRIPT} dans ${CONTENEUR}"
docker exec -i -e GRAPH_ROOT="${GRAPH_ROOT:-s3a://lake/gold/graph_analysis}" \
  "${CONTENEUR}" \
  /opt/bitnami/spark/bin/spark-shell \
    --master spark://spark-master:7077 \
    --total-executor-cores 4 \
    --executor-memory 1500m \
    --conf spark.sql.shuffle.partitions=4 \
    -i "${SCRIPT}"
