"""Milestone 1: prove that this Codespace can reach NYC Open Data and Databricks."""
import os
import sys

import requests
from databricks import sql

NYC_URL = "https://data.cityofnewyork.us/resource/43nn-pn8j.json"
SETTINGS = ["DATABRICKS_HOST", "DATABRICKS_HTTP_PATH", "DATABRICKS_TOKEN"]


def check_nyc():
    response = requests.get(
        NYC_URL,
        params={"$select": "count(*) as row_count, max(inspection_date) as latest"},
        timeout=60,
    )
    response.raise_for_status()
    result = response.json()[0]
    return f"{int(result['row_count']):,} rows, latest inspection {result['latest'][:10]}"


def check_databricks():
    missing = [name for name in SETTINGS if not os.getenv(name)]
    if missing:
        raise RuntimeError("missing Codespaces secrets: " + ", ".join(missing))
    host = os.environ["DATABRICKS_HOST"].removeprefix("https://").rstrip("/")
    with sql.connect(
        server_hostname=host,
        http_path=os.environ["DATABRICKS_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT current_catalog()")
            catalog = cursor.fetchone()[0]
            # dbt needs to create schemas and tables, so test that permission too.
            cursor.execute("CREATE SCHEMA IF NOT EXISTS connection_check")
            cursor.execute("CREATE OR REPLACE TABLE connection_check.ping AS SELECT 1 AS ok")
            cursor.execute("SELECT ok FROM connection_check.ping")
            assert cursor.fetchone()[0] == 1
            cursor.execute("DROP TABLE connection_check.ping")
            cursor.execute("DROP SCHEMA connection_check")
    return f"connected, can create tables in catalog '{catalog}'"


failed = False
for name, check in [("NYC Open Data", check_nyc), ("Databricks", check_databricks)]:
    try:
        print(f"PASS  {name}: {check()}")
    except Exception as error:
        failed = True
        print(f"FAIL  {name}: {error}")
sys.exit(failed)
