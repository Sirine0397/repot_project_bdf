# World air route network: most connected airports

Big Data Framework final project, ECE ING4.
Authors: MISSOUM Sirine and DE LONGEAUX Tanguy.

## Our question

Which airports in the world are the most connected? For each airport we count how many different airports
you can reach with a direct flight. The answer is the gold table airport_connectivity. We rebuilt it from a
star schema and checked it again from the raw files with another tool.

Result: Frankfurt comes first with 239 direct destinations, then Paris-Charles de Gaulle (237) and
Amsterdam (232). 3,199 airports are ranked.

## Dataset

OpenFlights (https://github.com/jpatokal/openflights, folder data), licence ODbL 1.0: airports, airlines
and routes, 3.9 MB in total. Downloaded on 9 December 2026 and again on 11 December 2026.

## Pipeline

OpenFlights → Kubernetes Job → S3 bronze → silver with dbt + DuckDB and with Spark (same results) →
Iceberg tables registered in Polaris → gold tables and star schema with Trino → independent check with
DuckDB from the raw files (0 differences).

## Where the data is on S3

The bucket is our Onyxia namespace: user-s-missoum-ece, and user-t-delongeaux-ece for the gold layer.

- Raw files: bronze/openflights/ (airports.data, airlines.data, routes.data)
- Silver: silver/dbt/ and silver/spark/ in Parquet, warehouse/silver/ in Iceberg
- Gold: warehouse/gold/ in Iceberg (Polaris catalog, schema gold in Trino)

## How to run it

We used the Onyxia vscode-pyspark service with the image of the labs (py3.13.15-spark4.1.1), the admin
role, kubectl, helm, uv and the S3 profile of Onyxia.

1. Bronze: create the ConfigMap s3-config and the Secret s3-credentials, then apply k8s/job-upload-bronze.yaml.
2. Silver with dbt: in src/openflights, run uv run dbt build (27 out of 27 should pass).
3. Silver with Spark: start pyspark with the Iceberg package of the labs, then run src/spark/silver_openflights.py.
4. Polaris: install the chart k8s/polaris/deployment with helm, then run src/spark/register_polaris.py in pyspark.
5. Trino: install the chart k8s/trino/deployment with helm.
6. Gold: run src/trino/gold_openflights.py, then src/trino/star_schema.py.
7. Check: run src/verification/verify_gold.py, it should print VERIFICATION PASSED.

Every step can be run again: the files and tables are overwritten. If you get 403 errors, the S3 keys have
expired (after about 12 hours): paste the AWS script of Onyxia again and recreate the Secrets
s3-credentials and polaris-s3.

## Who did what

We both worked on the dbt project. Sirine also did the ingestion, the Spark silver and Polaris. Tanguy also
did Trino, the gold layer, the star schema and the verification.

## Evidence

The screenshots are in the evidence folder (01_capture_bdf to 18_capture_bdf). Each one shows the
namespace and the date, and they are listed in our report.
