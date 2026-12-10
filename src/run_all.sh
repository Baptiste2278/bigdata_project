#!/usr/bin/env bash
# Pipeline complet, rejouable. Usage : bash src/run_all.sh
set -euo pipefail
cd "$(dirname "$0")/.."
source src/env.sh
eval "$(aws configure export-credentials --profile default --format env)"
mkdir -p logs
echo "[$(date -u +%FT%TZ)] namespace=$KUBERNETES_NAMESPACE run_all start"
SPARK_OPTS=(--master 'local[2]' --driver-memory 1g --conf spark.sql.shuffle.partitions=4
            --conf spark.ui.enabled=false --packages "$ICEBERG_PACKAGE")

# 1. Bronze : configuration, identifiants S3 temporaires, puis Job Kubernetes
kubectl create configmap ingest-config \
  --from-literal=AWS_ENDPOINT_URL="$S3_ENDPOINT_URL" --from-literal=AWS_DEFAULT_REGION=us-east-1 \
  --from-literal=BUCKET="$LAB_BUCKET_NAME" --from-literal=BRONZE_PREFIX="$BRONZE_PREFIX" \
  --from-literal=SOURCE_BASE_URL="$SOURCE_BASE_URL" --dry-run=client -o yaml | kubectl apply -f -
aws configure export-credentials --profile default --format env-no-export \
  | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > s3.env
kubectl create secret generic s3-credentials --from-env-file=s3.env --dry-run=client -o yaml | kubectl apply -f -
rm s3.env
kubectl delete job ingest-bronze-openflights --ignore-not-found
kubectl apply -f k8s/job-ingest-bronze.yaml
kubectl wait --for=condition=complete job/ingest-bronze-openflights --timeout=180s
kubectl logs job/ingest-bronze-openflights -c upload | tail -3

# 2. Silver, 3. Gold (validation + export Parquet)
spark-submit "${SPARK_OPTS[@]}" src/bigdata_project/bronze_to_silver.py > logs/silver.log 2>&1
grep -E "bronze=|done" logs/silver.log
spark-submit "${SPARK_OPTS[@]}" src/bigdata_project/silver_to_gold.py > logs/gold.log 2>&1
grep -E "validation|done" logs/gold.log

# 4. Vérification indépendante
bash src/verify_raw.sh
echo "SET VARIABLE bucket = 's3://$LAB_BUCKET_NAME';" > init.sql
duckdb -init init.sql -c ".read src/sql/verify_bronze.sql"
echo "[$(date -u +%FT%TZ)] run_all done"
