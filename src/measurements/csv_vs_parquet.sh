#!/usr/bin/env bash
# Data read by the same query on the raw CSV file and on Parquet (CSV vs. Parquet section of the DuckDB lab).
# Usage, from the repository root, after the DuckDB lab: bash src/measurements/csv_vs_parquet.sh
aws s3 --profile 'default' ls "s3://$LAB_BUCKET_NAME/bronze/openflights/routes.data"
aws s3 --profile 'default' ls "s3://$LAB_BUCKET_NAME/analytics/openflights/routes.parquet"
for query in \
  "FROM read_csv(getvariable('bucket') || '/bronze/openflights/routes.data', header=false, nullstr='\N', strict_mode=false) SELECT column3, count(*) GROUP BY column3" \
  "FROM read_parquet(getvariable('bucket') || '/analytics/openflights/routes.parquet') SELECT source_airport_id, count(*) GROUP BY source_airport_id"
do
  echo "$query"
  duckdb -init init.sql -c "SET enable_external_file_cache = false; EXPLAIN ANALYZE $query" 2>/dev/null \
  | grep -E 'in:|#GET|Total Time'
done
