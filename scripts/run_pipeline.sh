#!/bin/sh
# Runs every pipeline stage in order inside the `pipeline` container.
# Each stage is its own Spark application, as in the class lab.
set -eu
cd /home/iceberg
SUBMIT="spark-submit --driver-memory 3g --conf spark.ui.enabled=false"

echo "== [1/5] extract sources -> s3://ds4300-lake/raw (bronze)"
$SUBMIT jobs/extract_to_bronze.py
echo "== [2/5] bronze -> silver Iceberg tables"
$SUBMIT jobs/bronze_to_silver.py
echo "== [3/5] silver -> gold Iceberg tables"
$SUBMIT jobs/silver_to_gold.py
echo "== [4/5] Athena saved queries"
python3 jobs/serve_athena.py
echo "== [5/5] validation"
$SUBMIT jobs/validate.py
echo "== pipeline finished"
