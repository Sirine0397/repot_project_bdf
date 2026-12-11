"""Bronze to silver with Spark DataFrames (lab-pyspark-silver), applied to OpenFlights.

Run from the repository root, inside the PySpark shell of the lab:
    pyspark --master local[*] --driver-memory 1g --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0
    >>> exec(open("src/spark/silver_openflights.py").read())
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

os.environ["LAB_BUCKET_NAME"] = os.environ["KUBERNETES_NAMESPACE"]
BUCKET = os.environ["LAB_BUCKET_NAME"]
BRONZE = f"s3a://{BUCKET}/bronze/openflights"

# Adapt to the Spark and Scala versions of your environment
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"

# As advised in the Polaris lab: restart the session of the shell so that every option below is applied
try:
    spark.stop()
except NameError:
    pass

spark = (
    SparkSession.builder
    .appName("openflights-silver-pyspark")
    .master("local[*]")
    # S3 access
    .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
    )
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    # Iceberg
    .config("spark.jars.packages", ICEBERG_PACKAGE)
    .config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    )
    .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lab.type", "hadoop")
    .config("spark.sql.catalog.lab.warehouse", f"s3a://{BUCKET}/warehouse")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# ---------------------------------------------------------------- Bronze layer
# The OpenFlights files have no header and use \N for missing values.
# Every column is read as a string (no inferSchema) and typed in the silver layer, like all_varchar in dbt.
def read_bronze(name, columns):
    return spark.read.csv(f"{BRONZE}/{name}.data", header=False, nullValue="\\N").toDF(*columns)

airports_bronze = read_bronze("airports", [
    "airport_id", "airport_name", "city", "country", "iata", "icao", "latitude", "longitude",
    "altitude", "timezone", "dst", "tz_database", "type", "source",
])
airlines_bronze = read_bronze("airlines", [
    "airline_id", "airline_name", "alias", "iata", "icao", "callsign", "country", "active",
])
routes_bronze = read_bronze("routes", [
    "airline", "airline_id", "source_airport", "source_airport_id",
    "destination_airport", "destination_airport_id", "codeshare", "stops", "equipment",
])
routes_bronze.show(3, truncate=False)

# ---------------------------------------------------------------- Silver layer
# Same rules as the dbt models stg_airports, stg_airlines and stg_routes. Only the engine changes.
airports_typed = airports_bronze.select(
    F.col("airport_id").try_cast("int").alias("airport_id"),
    F.trim("airport_name").alias("airport_name"),
    F.trim("city").alias("city"),
    F.trim("country").alias("country"),
    F.trim("iata").alias("iata_code"),
    F.col("latitude").try_cast("double").alias("latitude"),
    F.col("longitude").try_cast("double").alias("longitude"),
)
stg_airports = (
    airports_typed
    .filter(
        F.col("airport_id").isNotNull()
        & F.col("latitude").between(-90, 90)
        & F.col("longitude").between(-180, 180)
    )
    .withColumn("row_number", F.row_number().over(Window.partitionBy("airport_id").orderBy("airport_name")))
    .filter(F.col("row_number") == 1)
    .drop("row_number")
)

airlines_typed = airlines_bronze.select(
    F.col("airline_id").try_cast("int").alias("airline_id"),
    F.trim("airline_name").alias("airline_name"),
    F.trim("iata").alias("iata_code"),
    F.trim("country").alias("country"),
    (F.upper(F.trim("active")) == "Y").alias("is_active"),
)
stg_airlines = (
    airlines_typed
    .filter(F.col("airline_id") > 0)
    .withColumn("row_number", F.row_number().over(Window.partitionBy("airline_id").orderBy("airline_name")))
    .filter(F.col("row_number") == 1)
    .drop("row_number")
)

routes_typed = routes_bronze.select(
    F.trim("airline").alias("airline"),
    F.col("airline_id").try_cast("int").alias("airline_id"),
    F.trim("source_airport").alias("source_airport"),
    F.col("source_airport_id").try_cast("int").alias("source_airport_id"),
    F.trim("destination_airport").alias("destination_airport"),
    F.col("destination_airport_id").try_cast("int").alias("destination_airport_id"),
    F.coalesce(F.upper(F.trim("codeshare")) == "Y", F.lit(False)).alias("is_codeshare"),
    F.col("stops").try_cast("int").alias("stops"),
    F.trim("equipment").alias("equipment"),
)
known_airports = stg_airports.select("airport_id")
stg_routes = (
    routes_typed
    # keep only the routes whose two airports exist in the silver airports (semi joins)
    .join(known_airports.withColumnRenamed("airport_id", "source_airport_id"), "source_airport_id", "left_semi")
    .join(known_airports.withColumnRenamed("airport_id", "destination_airport_id"), "destination_airport_id", "left_semi")
    .filter(F.col("source_airport_id") != F.col("destination_airport_id"))
    .withColumn(
        "route_id",
        F.row_number().over(Window.orderBy("airline", "source_airport_id", "destination_airport_id", "equipment")),
    )
)

# Computed once and kept in memory (exercise 3 of the lab), then reused by the checks and the writes
stg_airports, stg_airlines, stg_routes = stg_airports.cache(), stg_airlines.cache(), stg_routes.cache()
n_airports, n_airlines, n_routes = stg_airports.count(), stg_airlines.count(), stg_routes.count()
print("airports:", n_airports, "| airlines:", n_airlines, "| routes:", n_routes)
print("routes rejected:", routes_bronze.count() - n_routes)

# No duplicated key in the silver layer (same role as the unique tests of dbt)
assert stg_airports.select("airport_id").distinct().count() == n_airports
assert stg_airlines.select("airline_id").distinct().count() == n_airlines
assert stg_routes.select("route_id").distinct().count() == n_routes

# ---------------------------------------------------------------- Write the silver layer as Parquet
for name, df in [("airports", stg_airports), ("airlines", stg_airlines), ("routes", stg_routes)]:
    df.write.mode("overwrite").parquet(f"s3a://{BUCKET}/silver/spark/{name}.parquet")

assert spark.read.parquet(f"s3a://{BUCKET}/silver/spark/routes.parquet").count() == n_routes

# ---------------------------------------------------------------- Write the silver layer as Iceberg tables
spark.sql("CREATE NAMESPACE IF NOT EXISTS lab.silver")
stg_airports.writeTo("lab.silver.airports").createOrReplace()
stg_airlines.writeTo("lab.silver.airlines").createOrReplace()
stg_routes.writeTo("lab.silver.routes").createOrReplace()

assert spark.table("lab.silver.airports").count() == n_airports
assert spark.table("lab.silver.airlines").count() == n_airlines
assert spark.table("lab.silver.routes").count() == n_routes

spark.sql("SELECT snapshot_id, operation, committed_at FROM lab.silver.routes.snapshots").show(truncate=False)
print("SILVER SPARK OK")
