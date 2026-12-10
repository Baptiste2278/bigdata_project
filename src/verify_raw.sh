#!/usr/bin/env bash
# Vérification indépendante : awk sur le brut, sans Spark ni Iceberg
set -euo pipefail
echo "[$(date -u +%FT%TZ)] namespace=$KUBERNETES_NAMESPACE verify_raw"
TMP=$(mktemp -d)
aws s3 --profile default cp "s3://$LAB_BUCKET_NAME/bronze/openflights/routes.dat" "$TMP/routes.dat" --only-show-errors
cd "$TMP" && sha256sum routes.dat
echo "CDG routes directes      : $(awk -F, '$3 == "CDG" && $8 == 0' routes.dat | wc -l)"
echo "CDG destinations uniques : $(awk -F, '$3 == "CDG" && $8 == 0 {print $5}' routes.dat | sort -u | wc -l)"
