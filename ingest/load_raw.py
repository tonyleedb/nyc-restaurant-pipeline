"""Load the current NYC restaurant inspection snapshot into a raw Databricks table.

Raw means unchanged: every source column is kept as text, plus two columns that
record where each row came from and when it was loaded. Cleaning happens later, in dbt.
"""
import gzip
import json
import os
import tempfile

import requests
from databricks import sql

SOURCE_URL = "https://data.cityofnewyork.us/resource/43nn-pn8j.json"
PAGE_SIZE = 50_000

SCHEMA = "workspace.raw"
TABLE = f"{SCHEMA}.restaurant_inspections"
VOLUME_PATH = "/Volumes/workspace/raw/landing/restaurant_inspections"

COLUMNS = [
    "camis", "dba", "boro", "building", "street", "zipcode", "phone",
    "cuisine_description", "inspection_date", "action", "violation_code",
    "violation_description", "critical_flag", "score", "grade", "grade_date",
    "record_date", "inspection_type", "latitude", "longitude",
    "community_board", "council_district", "census_tract", "bin", "bbl", "nta",
]


def query_source(params):
    response = requests.get(SOURCE_URL, params=params, timeout=120)
    response.raise_for_status()
    return response.json()


def get_source_state():
    """Return the snapshot date and row count that the source reports right now."""
    row = query_source({"$select": "max(record_date) as snapshot, count(*) as row_count"})[0]
    return row["snapshot"][:10], int(row["row_count"])


def download(path):
    """Write every source row to a compressed file, one JSON object per line."""
    written = 0
    with gzip.open(path, "wt", encoding="utf-8") as file:
        while True:
            rows = query_source({
                "$select": ",".join(COLUMNS),
                "$order": ":id",  # without a fixed order, pages can overlap or skip rows
                "$limit": PAGE_SIZE,
                "$offset": written,
            })
            for row in rows:
                file.write(json.dumps(row) + "\n")
            written += len(rows)
            print(f"  downloaded {written:,} rows")
            if len(rows) < PAGE_SIZE:
                return written


def create_objects(cursor):
    columns = ",\n  ".join(f"{name} STRING" for name in COLUMNS)
    cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
    cursor.execute(f"CREATE VOLUME IF NOT EXISTS {SCHEMA}.landing")
    cursor.execute(
        f"CREATE TABLE IF NOT EXISTS {TABLE} (\n  {columns},\n"
        "  _source_file STRING,\n  _loaded_at TIMESTAMP\n)"
    )


def count_snapshot_rows(cursor, snapshot):
    cursor.execute(f"SELECT count(*) FROM {TABLE} WHERE left(record_date, 10) = '{snapshot}'")
    return cursor.fetchone()[0]


def copy_into_raw(cursor, file_name):
    cursor.execute(f"""
        COPY INTO {TABLE}
        FROM (
          SELECT {", ".join(COLUMNS)},
                 _metadata.file_path AS _source_file,
                 current_timestamp() AS _loaded_at
          FROM '{VOLUME_PATH}'
        )
        FILEFORMAT = JSON
        FILES = ('{file_name}')
        FORMAT_OPTIONS ('primitivesAsString' = 'true')
    """)


def main():
    snapshot, expected = get_source_state()
    print(f"Source snapshot {snapshot} has {expected:,} rows")

    with tempfile.TemporaryDirectory() as folder, sql.connect(
        server_hostname=os.environ["DATABRICKS_HOST"].removeprefix("https://").rstrip("/"),
        http_path=os.environ["DATABRICKS_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
        staging_allowed_local_path=folder,
    ) as connection, connection.cursor() as cursor:
        create_objects(cursor)
        already_loaded = count_snapshot_rows(cursor, snapshot)
        if already_loaded:
            print(f"Nothing to do: {already_loaded:,} rows already loaded for {snapshot}")
            return

        file_name = f"snapshot_{snapshot}.json.gz"
        local_path = os.path.join(folder, file_name)
        downloaded = download(local_path)
        if downloaded != expected or get_source_state() != (snapshot, expected):
            raise RuntimeError("The source changed during the download. Run this again.")

        cursor.execute(f"PUT '{local_path}' INTO '{VOLUME_PATH}/{file_name}' OVERWRITE")
        copy_into_raw(cursor, file_name)

        loaded = count_snapshot_rows(cursor, snapshot)
        if loaded != expected:
            raise RuntimeError(f"Expected {expected:,} rows but the table has {loaded:,}")
        print(f"Loaded {loaded:,} rows into {TABLE}")


if __name__ == "__main__":
    main()
