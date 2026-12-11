"""Gold layer as a star schema with Trino (lab "star schema"), applied to
OpenFlights.

Run from the repository root, after src/trino/gold_openflights.py:
uv run python src/trino/star_schema.py
"""

import os
from datetime import datetime

import pandas as pd
import trino

pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 20)

conn = trino.dbapi.connect(
    host=os.environ["TRINO_HOST"],
    port=int(os.environ["TRINO_PORT"]),
    user=os.environ["TRINO_USER"],
    http_scheme="http",
    catalog="lakehouse",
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

# Restart method: drop the fact table before its dimensions
for table in ["fact_routes", "dim_airport", "dim_airline"]:
    sql(f"DROP TABLE IF EXISTS lakehouse.gold.{table}")

# Dimensions
# Generated surrogate keys; the silver identifier is kept as an attribute
sql("""
    CREATE TABLE lakehouse.gold.dim_airport AS
    SELECT
        row_number() OVER (ORDER BY airport_id) AS airport_key,
        airport_id,
        iata_code,
        airport_name,
        city,
        country,
        latitude,
        longitude
    FROM lakehouse.silver.airports
""")

sql("""
    CREATE TABLE lakehouse.gold.dim_airline AS
    SELECT
        row_number() OVER (ORDER BY airline_id) AS airline_key,
        airline_id,
        iata_code,
        airline_name,
        country,
        is_active
    FROM lakehouse.silver.airlines
""")

# Fact table
# Grain: one row per route, as in silver.routes.
# LEFT JOIN keeps routes with unknown airlines or airports.
sql("""
    CREATE TABLE lakehouse.gold.fact_routes AS
    SELECT
        r.route_id,
        al.airline_key,
        s.airport_key AS source_airport_key,
        d.airport_key AS destination_airport_key,
        r.is_codeshare,
        r.stops,
        r.equipment
    FROM lakehouse.silver.routes AS r
    LEFT JOIN lakehouse.gold.dim_airline AS al
        ON al.airline_id = r.airline_id
    LEFT JOIN lakehouse.gold.dim_airport AS s
        ON s.airport_id = r.source_airport_id
    LEFT JOIN lakehouse.gold.dim_airport AS d
        ON d.airport_id = r.destination_airport_id
""")

print(
    sql("""
    SELECT 'dim_airport' AS table_name, count(*) AS row_count
    FROM lakehouse.gold.dim_airport

    UNION ALL

    SELECT 'dim_airline', count(*)
    FROM lakehouse.gold.dim_airline

    UNION ALL

    SELECT 'fact_routes', count(*)
    FROM lakehouse.gold.fact_routes
    """)
)

# Query the star
# Routes by country of departure and airline, using only the star schema
print(
    sql("""
    SELECT
        s.country,
        al.airline_name,
        count(*) AS routes,
        count_if(f.is_codeshare) AS codeshare_routes
    FROM lakehouse.gold.fact_routes AS f
    JOIN lakehouse.gold.dim_airport AS s
        ON s.airport_key = f.source_airport_key
    JOIN lakehouse.gold.dim_airline AS al
        ON al.airline_key = f.airline_key
    GROUP BY s.country, al.airline_name
    ORDER BY routes DESC
    LIMIT 10
    """)
)

# Rebuild airport connectivity from the star, without reading silver
star_top = sql("""
    SELECT
        s.iata_code,
        count(*) AS outgoing_routes,
        count(DISTINCT f.destination_airport_key) AS destinations
    FROM lakehouse.gold.fact_routes AS f
    JOIN lakehouse.gold.dim_airport AS s
        ON s.airport_key = f.source_airport_key
    GROUP BY s.iata_code, s.airport_id
    ORDER BY destinations DESC, s.airport_id
    LIMIT 10
""")

print(star_top)

gold_top = sql("""
    SELECT
        iata_code,
        outgoing_routes,
        destinations
    FROM lakehouse.gold.airport_connectivity
    ORDER BY destinations DESC, airport_id
    LIMIT 10
""")

print(gold_top)

# Validation
silver_routes = sql(
    "SELECT count(*) AS v FROM lakehouse.silver.routes"
).iloc[0, 0]

fact_routes = sql(
    "SELECT count(*) AS v FROM lakehouse.gold.fact_routes"
).iloc[0, 0]

silver_stops = sql(
    "SELECT sum(stops) AS v FROM lakehouse.silver.routes"
).iloc[0, 0]

fact_stops = sql(
    "SELECT sum(stops) AS v FROM lakehouse.gold.fact_routes"
).iloc[0, 0]

# No route is lost or duplicated by the key lookups
assert silver_routes == fact_routes, (
    f"{silver_routes} != {fact_routes}"
)

assert silver_stops == fact_stops, (
    f"{silver_stops} != {fact_stops}"
)

# Every route finds its two airport rows
unmatched_airports = sql("""
    SELECT count(*) AS v
    FROM lakehouse.gold.fact_routes AS f
    LEFT JOIN lakehouse.gold.dim_airport AS s
        ON s.airport_key = f.source_airport_key
    LEFT JOIN lakehouse.gold.dim_airport AS d
        ON d.airport_key = f.destination_airport_key
    WHERE s.airport_key IS NULL
       OR d.airport_key IS NULL
""").iloc[0, 0]

assert unmatched_airports == 0, (
    f"{unmatched_airports} routes without a complete airport row"
)

# Routes without an airline row
missing_airline = sql("""
    SELECT count(*) AS v
    FROM lakehouse.gold.fact_routes
    WHERE airline_key IS NULL
""").iloc[0, 0]

orphan_airline_routes = sql("""
    SELECT count(*) AS v
    FROM lakehouse.silver.routes AS r
    LEFT JOIN lakehouse.silver.airlines AS al
        ON al.airline_id = r.airline_id
    WHERE al.airline_id IS NULL
""").iloc[0, 0]

print("routes without an airline row:", missing_airline)

assert missing_airline == orphan_airline_routes, (
    f"{missing_airline} != {orphan_airline_routes}"
)

# The star gives the same top 10 as the gold table
assert star_top.equals(gold_top), (
    "the star and airport_connectivity disagree"
)

print("STAR SCHEMA OK")

conn.close()
