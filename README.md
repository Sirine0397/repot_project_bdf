# World air route network: most connected airports

**Authors:** MISSOUM Sirine, DE LONGEAUX Tanguy

**Problem statement.** Which airports are the most connected, measured by their number of distinct direct
destinations? The answer is the gold table `airport_connectivity`, rebuilt from a star schema and verified
independently from the raw files.

**Dataset.** OpenFlights airports, airlines and routes, https://github.com/jpatokal/openflights (folder `data/`),
license ODbL-1.0, downloaded on 2026-12-09 and reloaded on 2026-12-11, 3,901,269 bytes.

**Prerequisites.** Onyxia `vscode-pyspark` service, image `inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1`,
Kubernetes role `admin`, `kubectl`, `helm`, `uv` (Python 3.13) and the S3 profile `default` of Onyxia.

## Pipeline

```text
OpenFlights ──Job──→ S3 bronze ──┬── dbt + DuckDB ──→ silver Parquet (same counts as Spark)
                                 └── Spark ──→ silver Iceberg ──→ Polaris ──→ Trino ──→ gold Iceberg
S3 bronze ──→ DuckDB check ←── compared with ── gold airport_connectivity  ⇒  VERIFICATION PASSED
```

## S3 paths

Bucket = Onyxia namespace (`user-s-missoum-ece`; `user-t-delongeaux-ece` for the gold layer).

- Raw: `s3://<bucket>/bronze/openflights/{airports,airlines,routes}.data`
- Silver: `s3://<bucket>/silver/dbt/`, `s3://<bucket>/silver/spark/`, Iceberg `s3://<bucket>/warehouse/silver/`
- Gold: Iceberg `s3://<bucket>/warehouse/gold/` (catalog Polaris, schema `gold` in Trino)

## Reproduction

1. Bronze: create the ConfigMap `s3-config` and the Secret `s3-credentials`, then `kubectl apply -f k8s/job-upload-bronze.yaml`.
2. Silver dbt: `cd src/openflights && uv run dbt build`.
3. Silver Spark: `pyspark --master local[*] --driver-memory 1g --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0`,
   then `exec(open("src/spark/silver_openflights.py").read())`.
4. Polaris: `helm upgrade --install polaris k8s/polaris/deployment --wait`, then `exec(open("src/spark/register_polaris.py").read())`.
5. Trino: `helm upgrade --install trino k8s/trino/deployment --wait`.
6. Gold: `uv run python src/trino/gold_openflights.py`, then `uv run python src/trino/star_schema.py`.
7. Verification: `uv run python src/verification/verify_gold.py` prints `VERIFICATION PASSED`.

Every step can be run again (overwrite, `createOrReplace`, tables dropped first). Expired S3 credentials: paste
the AWS CLI script of Onyxia again, then recreate the Secrets `s3-credentials` and `polaris-s3`.

**Evidence:** numbered screenshots in `evidence/` (namespace, date and time visible), referenced in the report.
