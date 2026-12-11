# World air route network: most connected airports

## Authors

MISSOUM Sirine, DE LONGEAUX Tanguy

## Prerequisites

Onyxia `vscode-pyspark` service with image `inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1`,
Kubernetes role `admin`, `kubectl`, `helm`, `uv` (Python 3.13), the DuckDB CLI and the S3 profile
`default` of Onyxia.

## Dataset

OpenFlights airports, airlines and routes, https://github.com/jpatokal/openflights (folder `data/`),
license ODbL-1.0, downloaded on 2026-12-09 and reloaded on 2026-12-11, 3,901,269 bytes
(airports 1,127,225; airlines 396,896; routes 2,377,148).

## Problem statement

Which airports are the most connected, measured by their number of distinct direct destinations?
The answer is the gold table `airport_connectivity`, rebuilt from a star schema and verified
independently from the raw files.

## Pipeline

```text
OpenFlights (GitHub, data/)
    │
    │ Kubernetes Job upload-bronze (curl + aws s3 cp)
    ▼
S3 bronze/openflights/
    ├── airports.data
    ├── airlines.data
    └── routes.data
    │
    ├──────────────────────────────┐
    │                              │
    │ dbt + DuckDB                 │ Spark (local[*])
    ▼                              ▼
S3 silver/dbt/*.parquet        S3 silver/spark/*.parquet
    ├── stg_airports               + Iceberg warehouse/silver/
    ├── stg_airlines                   ├── airports
    ├── stg_routes                     ├── airlines
    └── stg_routes_quarantine          └── routes
    │                                  │
    └── same counts as Spark ──────────┤
        (66,770 routes)                │ register_table
                                       ▼
                                Polaris catalog
                                       │
                                       │ Iceberg REST (OAuth2)
                                       ▼
                                     Trino
                                       │
                                       │ CREATE TABLE AS SELECT
                                       ▼
                             Iceberg warehouse/gold/
                                 ├── airport_connectivity   ◄── final dataset
                                 ├── airline_activity
                                 ├── dim_airport
                                 ├── dim_airline
                                 └── fact_routes
                                       │
                                       │ compared with
                                       ▼
                         DuckDB on S3 bronze (raw files)
                                       │
                                       ▼
                              VERIFICATION PASSED
                       (3,199 airports, 0 difference)
```

## S3 paths

The bucket is the Onyxia namespace (`user-s-missoum-ece`, and `user-t-delongeaux-ece` for the gold layer).

- Raw: `s3://<bucket>/bronze/openflights/{airports,airlines,routes}.data`
- Silver: `s3://<bucket>/silver/dbt/`, `s3://<bucket>/silver/spark/`, Iceberg `s3://<bucket>/warehouse/silver/`
- Gold: Iceberg `s3://<bucket>/warehouse/gold/` (catalog Polaris, schema `gold` in Trino)

## Reproduction

1. Bronze: create the ConfigMap `s3-config` and the Secret `s3-credentials`, then
   `kubectl apply -f k8s/job-upload-bronze.yaml`.
2. Silver dbt: `cd src/openflights && uv run dbt build`.
3. Silver Spark: `pyspark --master local[*] --driver-memory 1g --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0`,
   then `exec(open("src/spark/silver_openflights.py").read())`.
4. Polaris: `helm upgrade --install polaris k8s/polaris/deployment --wait`, then
   `exec(open("src/spark/register_polaris.py").read())` in PySpark.
5. Trino: `helm upgrade --install trino k8s/trino/deployment --wait`.
6. Gold: `uv run python src/trino/gold_openflights.py`, then `uv run python src/trino/star_schema.py`.
7. Verification: `uv run python src/verification/verify_gold.py` prints `VERIFICATION PASSED`.

Restart: every step can be run again (the Job overwrites the bronze, Spark uses `overwrite` and
`createOrReplace`, the Trino scripts drop their tables first). Expired S3 credentials: paste the
AWS CLI script of Onyxia again, then recreate the Secrets `s3-credentials` and `polaris-s3`.

## Evidence

Numbered screenshots in `evidence/` (namespace, date and time visible on each), referenced in the report.
