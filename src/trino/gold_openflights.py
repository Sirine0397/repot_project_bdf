"""Silver to gold with Trino (lab "Silver to gold with Trino"), applied to
OpenFlights.

Run from the repository root:
uv run python src/trino/gold_openflights.py
"""

import os
from datetime import datetime

import pandas as pd
import trino

pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 20)

CATALOG = "lakehouse"

conn = trino.dbapi.connect(
    host=os.environ["TRINO_HOST"],
    port=int(os.environ["TRINO_PORT"]),
    user=os.environ["TRINO_USER"],
    http_scheme="http",
    catalog=CATALOG,
)


def sql(statement):
    cur = conn.cursor()
    cur.execute(statement)
    rows = cur.fetchall()
    columns = [c[0] for c in cur.description] if cur.description else []
    return pd.DataFrame(rows, columns=columns)


print(
    "==",
    datetime.now().isoformat(timespec="seconds"),
    "| namespace:",
    os.environ.get("KUBERNETES_NAMESPACE"),
)

print(sql("SELECT version()"))

# Catalogs, schemas and tables
print(sql("SHOW SCHEMAS FROM lakehouse"))
print(sql("SHOW TABLES FROM lakehouse.silver"))
print(sql("DESCRIBE lakehouse.silver.routes"))

# Query the silver layer
print(
    sql("""
    SELECT 'airports' AS table_name, count(*) AS row_count
    FROM lakehouse.silver.airports

    UNION ALL

    SELECT 'airlines', count(*)
    FROM lakehouse.silver.airlines

    UNION ALL

    SELECT 'routes', count(*)
    FROM lakehouse.silver.routes
    """)
)

# Consistency of the join keys
orphan_airline_routes = sql("""
    SELECT count(*) AS v
    FROM lakehouse.silver.routes AS r
    LEFT JOIN lakehouse.silver.airlines AS al
        ON al.airline_id = r.airline_id
    WHERE al.airline_id IS NULL
""").iloc[0, 0]

print("routes without a known airline:", orphan_airline_routes)

# Iceberg metadata of a silver table
print(
    sql("""
    SELECT snapshot_id, committed_at, operation
    FROM lakehouse.silver."routes$snapshots"
    ORDER BY committed_at
    """)
)

# Gold layer
sql("CREATE SCHEMA IF NOT EXISTS lakehouse.gold")

# Restart method: drop the tables first so the script can be run again
sql("DROP TABLE IF EXISTS lakehouse.gold.airport_connectivity")
sql("DROP TABLE IF EXISTS lakehouse.gold.airline_activity")

# Research question: which airports are the most connected?
sql("""
    CREATE TABLE lakehouse.gold.airport_connectivity AS
    SELECT
        a.airport_id,
        a.iata_code,
        a.airport_name,
        a.city,
        a.country,
        count(*) AS outgoing_routes,
        count(DISTINCT r.destination_airport_id) AS destinations,
        count(DISTINCT r.airline_id) AS airlines,
        rank() OVER (
            ORDER BY count(DISTINCT r.destination_airport_id) DESC
        ) AS connectivity_rank
    FROM lakehouse.silver.routes AS r
    JOIN lakehouse.silver.airports AS a
        ON a.airport_id = r.source_airport_id
    GROUP BY
        a.airport_id,
        a.iata_code,
        a.airport_name,
        a.city,
        a.country
""")

print(
    sql("""
    SELECT *
    FROM lakehouse.gold.airport_connectivity
    ORDER BY connectivity_rank
    LIMIT 10
    """)
)

# Activity of each airline: routes operated and routes sold in codeshare
sql("""
    CREATE TABLE lakehouse.gold.airline_activity AS
    SELECT
        al.airline_id,
        al.airline_name,
        al.country,
        count(*) AS routes,
        count_if(NOT r.is_codeshare) AS operated_routes,
        count_if(r.is_codeshare) AS codeshare_routes,
        count(DISTINCT r.source_airport_id) AS served_airports
    FROM lakehouse.silver.routes AS r
    JOIN lakehouse.silver.airlines AS al
        ON al.airline_id = r.airline_id
    GROUP BY
        al.airline_id,
        al.airline_name,
        al.country
""")

print(
    sql("""
    SELECT *
    FROM lakehouse.gold.airline_activity
    ORDER BY routes DESC
    LIMIT 10
    """)
)

print(sql("SHOW TABLES FROM lakehouse.gold"))

# Validation
silver_routes = sql(
    "SELECT count(*) AS v FROM lakehouse.silver.routes"
).iloc[0, 0]

gold_airport_routes = sql(
    "SELECT sum(outgoing_routes) AS v "
    "FROM lakehouse.gold.airport_connectivity"
).iloc[0, 0]

gold_airline_routes = sql(
    "SELECT sum(routes) AS v "
    "FROM lakehouse.gold.airline_activity"
).iloc[0, 0]

# No route lost or duplicated by the aggregations
assert silver_routes == gold_airport_routes, (
    f"{silver_routes} != {gold_airport_routes}"
)

assert silver_routes == gold_airline_routes + orphan_airline_routes, (
    f"{silver_routes} != "
    f"{gold_airline_routes} + {orphan_airline_routes}"
)

print("GOLD TRINO OK")

conn.close()
