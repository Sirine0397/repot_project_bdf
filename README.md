MISSOUM Sirine, DE LONGEAUX Tanguy

<h1 align="center">README: World air route network</h1>

<ins>Prerequisites</ins>

Onyxia vscode-pyspark service with the image of the labs, inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1,
the admin role, kubectl, helm, uv with Python 3.13, and the S3 profile default of Onyxia.

<ins>Dataset</ins>

\- Name: OpenFlights airports, airlines and routes

\- URL: https://github.com/jpatokal/openflights, folder data

\- Licence: ODbL 1.0

\- Downloaded on: 9 December 2026

\- Size: 3,901,269 bytes, so 3.9 MB

<ins>Problem statement</ins>

Which airports in the world are the most connected? For each airport, we count how many different airports you
can reach with a direct flight. The answer is the gold table airport_connectivity, checked again from the raw files.

<ins>S3 paths</ins>

The bucket is our Onyxia namespace: user-s-missoum-ece, and user-t-delongeaux-ece for the gold layer.

\- Raw data: s3://BUCKET/bronze/openflights/ with airports.data, airlines.data and routes.data

\- Silver: s3://BUCKET/silver/dbt/ and s3://BUCKET/silver/spark/ in Parquet, s3://BUCKET/warehouse/silver/ in Iceberg

\- Gold: s3://BUCKET/warehouse/gold/ in Iceberg, with the Polaris catalog and the schema gold in Trino

<ins>How to run it</ins>

Run the commands from the root of the repository.

1. Bronze: create the ConfigMap s3-config and the Secret s3-credentials, then run
   kubectl apply -f k8s/job-upload-bronze.yaml
2. Silver with dbt: cd src/openflights && uv run dbt build && cd ../..
   27 out of 27 should pass.
3. Silver with Spark: pyspark --master local[\*] --driver-memory 1g --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0
   then in pyspark: exec(open("src/spark/silver_openflights.py").read())
4. Polaris: create the Secrets polaris-s3 and polaris-credential like in the Polaris lab, then run
   helm upgrade --install polaris k8s/polaris/deployment --wait
   then in pyspark: exec(open("src/spark/register_polaris.py").read())
5. Trino: create the Secret trino-polaris-oauth and the ConfigMap polaris-config like in the Trino lab, then run
   helm upgrade --install trino k8s/trino/deployment --wait
6. Gold: uv run python src/trino/gold_openflights.py
   then uv run python src/trino/star_schema.py
7. Check: uv run python src/verification/verify_gold.py
   it should print VERIFICATION PASSED.

<ins>Restart</ins>

\- Every step can be run again: the Job overwrites the bronze files, Spark overwrites its tables and the Trino scripts drop their tables before creating them again.

\- If a step fails in the middle, we run it again from the beginning.

\- If we get 403 errors, the S3 keys have expired after about 12 hours: we paste the AWS script of Onyxia again and we recreate the Secrets s3-credentials and polaris-s3.

<ins>Who did what</ins>

We both worked on the dbt project. Sirine also did the ingestion, the Spark silver and Polaris. Tanguy also did
Trino, the gold layer, the star schema and the verification.

<ins>Evidence</ins>

Our screenshots are in the evidence folder, from 01_capture_bdf to 14_capture_bdf. On each one, we can see the
namespace and the date, and they are listed in our report.
