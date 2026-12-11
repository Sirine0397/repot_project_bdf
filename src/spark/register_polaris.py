"""Register the silver Iceberg tables in Polaris (lab "Govern Iceberg tables with Polaris").

Run from the repository root, inside the PySpark shell of the lab:
    pyspark --master local[*] --driver-memory 1g --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0 --conf spark.hadoop.fs.s3.impl=org.apache.hadoop.fs.s3a.S3AFileSystem
    >>> exec(open("src/spark/register_polaris.py").read())
"""
import os
from pyspark.sql import SparkSession

POLARIS_PRINCIPAL = "dev"  # "dev" or "analyst"
POLARIS_CREDENTIAL = os.environ[f"POLARIS_{POLARIS_PRINCIPAL.upper()}_CREDENTIAL"]

BUCKET = os.environ["LAB_BUCKET_NAME"]
POLARIS_URI = os.environ["POLARIS_URI"]
POLARIS_CATALOG = os.environ["POLARIS_CATALOG"]
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"

# As advised in the Polaris lab: stop the session of the shell and recreate it so that every option is applied
try:
    spark.stop()
except NameError:
    pass

spark = (
    SparkSession.builder
    .appName("lab-polaris")
    .master("local[*]")
    # S3 access, identical to the Spark lab
    .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
    .config(
        "spark.hadoop.fs.s3a.endpoint.region", os.environ.get("AWS_REGION"),
    )
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
    )
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.jars.packages", ICEBERG_PACKAGE)
    .config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    )
    # Hadoop catalog of the Spark lab
    .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lab.type", "hadoop")
    .config("spark.sql.catalog.lab.warehouse", f"s3a://{BUCKET}/warehouse")
    # Polaris catalog, REST API, principal chosen by POLARIS_PRINCIPAL
    .config("spark.sql.catalog.polaris", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.polaris.type", "rest")
    .config("spark.sql.catalog.polaris.uri", f"{POLARIS_URI}/api/catalog")
    .config("spark.sql.catalog.polaris.warehouse", POLARIS_CATALOG)
    .config("spark.sql.catalog.polaris.credential", POLARIS_CREDENTIAL)
    .config("spark.sql.catalog.polaris.scope", "PRINCIPAL_ROLE:ALL")
    # No credential vending on Ceph RGW: files are read with the S3A keys above
    .config("spark.sql.catalog.polaris.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
    .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
print("Polaris principal:", POLARIS_PRINCIPAL)
print(spark.sparkContext.getConf().get("spark.hadoop.fs.s3.impl", None))

# Check that the two catalogs are reachable
spark.sql("SHOW NAMESPACES IN lab").show()
spark.sql("SHOW NAMESPACES IN polaris").show()

# ---------------------------------------------------------------- Register the Silver tables in Polaris
# version-hint.text of each table holds 1 (checked with aws s3 cp, as in the lab): v1.metadata.json is registered
spark.sql("CREATE NAMESPACE IF NOT EXISTS polaris.silver")

for table in ["airports", "airlines", "routes"]:
    spark.sql(f"""
        CALL polaris.system.register_table(
          table => 'silver.{table}',
          metadata_file => 's3a://{BUCKET}/warehouse/silver/{table}/metadata/v1.metadata.json'
        )
    """).show(truncate=False)

spark.sql("SHOW TABLES IN polaris.silver").show()
spark.sql("""
    SELECT 'airports' AS table_name, count(*) AS row_count FROM polaris.silver.airports
    UNION ALL SELECT 'airlines', count(*) FROM polaris.silver.airlines
    UNION ALL SELECT 'routes', count(*) FROM polaris.silver.routes
""").show()
spark.sql("SELECT snapshot_id, operation, committed_at FROM polaris.silver.routes.snapshots").show(truncate=False)

# The registration copied no data: same counts through both catalogs. No output means OK.
for table in ["airports", "airlines", "routes"]:
    assert spark.table(f"polaris.silver.{table}").count() == spark.table(f"lab.silver.{table}").count()
print("POLARIS REGISTRATION OK")
