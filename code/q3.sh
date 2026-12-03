#!/usr/bin/env bash
# Q3 (shuffle): commands from the Phase 3 experiment.
# Run in WSL. MongoDB uses bds-mongodb; Spark uses the existing Lab07 stack.
# Review before running. New measurements may differ from original evidence.
set -euo pipefail

MONGO_CONTAINER="${MONGO_CONTAINER:-bds-mongodb}"
LAB07_DIR="${LAB07_DIR:-/mnt/c/Users/Sarah/EN601x12/lab07}"

# ---------------------------------------------------------------
# 1. Standalone deployment output and complete aggregation Explain
# ---------------------------------------------------------------
docker exec "$MONGO_CONTAINER" mongosh --quiet --eval '
var projectDB = db.getSiblingDB("project");
print(EJSON.stringify(db.adminCommand({ hello: 1 }), null, 2));
var q3Explain = projectDB.statcast.explain("executionStats").aggregate([
  { $match: { release_speed: { $type: "number" },
              pitch_type: { $type: "string", $ne: "" } } },
  { $group: { _id: "$pitch_type", pitch_count: { $sum: 1 },
              average_speed: { $avg: "$release_speed" } } },
  { $match: { pitch_count: { $gte: 1000 } } },
  { $sort: { average_speed: -1 } }
]);
print(EJSON.stringify(q3Explain, null, 2));
'

# ---------------------------------------------------------------
# 2. Create the Spark comparison script in the existing Lab07 scripts folder
# ---------------------------------------------------------------
cd "$LAB07_DIR"
mkdir -p results
# Requires scripts/lab07_skew.py and the existing Lab06 Parquet fact table.
cat > scripts/project_q3_shuffle.py <<'PYTHON'
from pyspark.sql import functions as F
from lab07_skew import mk_spark
import time
from lab07_skew import FACT_PATH
spark = mk_spark("project-q3-shuffle", {"spark.sql.adaptive.enabled": "false"})
fact = spark.read.parquet(FACT_PATH)
query = (fact.filter(F.col("release_speed").isNotNull() &
                     F.col("pitch_type").isNotNull() & (F.col("pitch_type") != ""))
         .groupBy("pitch_type")
         .agg(F.count("*").alias("pitch_count"),
              F.avg("release_speed").alias("average_speed"))
         .filter(F.col("pitch_count") >= 1000))
query.explain(mode="formatted")
for row in query.collect():
    print(row, flush=True)
print("Open http://127.0.0.1:4040 (or 4041). Holding UI for 15 minutes.", flush=True)
time.sleep(900)
spark.stop()

PYTHON

# ---------------------------------------------------------------
# 3. Submit the Spark query and keep its UI open for evidence
# ---------------------------------------------------------------
# Requires healthy Lab07 containers; do not start duplicate holding applications.
# Final sort is omitted in Spark: compare grouping/shuffle, not full-query latency.
docker compose exec -T spark-master spark-submit \
  --master spark://spark-master:7077 \
  --jars /opt/spark/extra-jars/hadoop-aws-3.3.4.jar,/opt/spark/extra-jars/aws-java-sdk-bundle-1.12.262.jar \
  /opt/lab07/scripts/project_q3_shuffle.py \
  2>&1 | tee results/Q3_spark_shuffle.txt


# While held open, inspect http://127.0.0.1:4040 (or 4041).
# Save SQL/DataFrame plan, Exchange records/bytes, and whether reads were local.
