"""Independent verification of the gold table airport_connectivity.

The number of destinations of every airport is recomputed directly from the
RAW bronze files, with another engine (DuckDB instead of Spark + Trino) and
without reading the silver layer.

Run from the repository root:
uv run python src/verification/verify_gold.py
"""

import os
from datetime import datetime

import duckdb
import pandas as pd
import trino

BUCKET = os.environ["LAB_BUCKET_NAME"]
BRONZE = f"s3://{BUCKET}/bronze/openflights"

print(
    "==",
    datetime.now().isoformat(timespec="seconds"),
    "| namespace:",
    os.environ.get("KUBERNETES_NAMESPACE"),
)

# Expected values: recomputed from Bronze with DuckDB
con = duckdb.connect()

con.sql("""
    CREATE SECRET s3_verification (
        TYPE s3,
        PROVIDER credential_chain,
        ENDPOINT 's3.seaweedfs.adm.adaltas.cloud',
        REGION 'us-east-1',
        URL_STYLE 'path'
    )
""")

expected = con.sql(f"""
    WITH airports AS (
        SELECT
            try_cast(airport_id AS INTEGER) AS airport_id
        FROM read_csv(
            '{BRONZE}/airports.data',
            header = false,
            nullstr = '\\N',
            strict_mode = false,
            all_varchar = true,
            names = [
                'airport_id', 'name', 'city', 'country',
                'iata', 'icao', 'latitude', 'longitude',
                'altitude', 'timezone', 'dst', 'tz',
                'type', 'source'
            ]
        )
        WHERE try_cast(latitude AS DOUBLE) BETWEEN -90 AND 90
          AND try_cast(longitude AS DOUBLE) BETWEEN -180 AND 180
    ),
    routes AS (
        SELECT
            try_cast(source_airport_id AS INTEGER) AS src,
            try_cast(destination_airport_id AS INTEGER) AS dst
        FROM read_csv(
            '{BRONZE}/routes.data',
            header = false,
            nullstr = '\\N',
            strict_mode = false,
            all_varchar = true,
            names = [
                'airline', 'airline_id', 'source_airport',
                'source_airport_id', 'destination_airport',
                'destination_airport_id', 'codeshare',
                'stops', 'equipment'
            ]
        )
    )
    SELECT
        src AS airport_id,
        count(*) AS outgoing_routes,
        count(DISTINCT dst) AS destinations
    FROM routes
    WHERE src IN (SELECT airport_id FROM airports)
      AND dst IN (SELECT airport_id FROM airports)
      AND src <> dst
    GROUP BY src
""").df()

con.close()

# Values from the pipeline: read from Trino
conn = trino.dbapi.connect(
    host=os.environ["TRINO_HOST"],
    port=int(os.environ["TRINO_PORT"]),
    user=os.environ["TRINO_USER"],
    http_scheme="http",
    catalog="lakehouse",
)

cur = conn.cursor()

cur.execute("""
    SELECT
        airport_id,
        iata_code,
        outgoing_routes,
        destinations,
        connectivity_rank
    FROM lakehouse.gold.airport_connectivity
""")

gold = pd.DataFrame(
    cur.fetchall(),
    columns=[c[0] for c in cur.description],
)

conn.close()

# Comparison
merged = gold.merge(
    expected,
    on="airport_id",
    how="outer",
    suffixes=("_gold", "_bronze"),
    indicator=True,
)

missing = merged[merged["_merge"] != "both"]

different = merged[
    (merged["_merge"] == "both")
    & (
        (merged["destinations_gold"] != merged["destinations_bronze"])
        | (
            merged["outgoing_routes_gold"]
            != merged["outgoing_routes_bronze"]
        )
    )
]

top10 = gold.sort_values(
    ["destinations", "airport_id"],
    ascending=[False, True],
).head(10)

print(
    top10.merge(
        expected,
        on="airport_id",
        suffixes=("_gold", "_bronze"),
    ).to_string(index=False)
)

print(f"airports compared: gold={len(gold)} bronze={len(expected)}")
print(f"airports present on one side only: {len(missing)}")
print(f"airports with a different value: {len(different)}")

if len(missing) == 0 and len(different) == 0:
    print("VERIFICATION PASSED")
else:
    print(
        merged.loc[
            missing.index.union(different.index)
        ].head(20).to_string(index=False)
    )
    print("VERIFICATION FAILED")
