"""
x_world Daily Sync Pipeline
============================
Fetches a MySQL-style .sql dump from a URL, parses INSERT statements,
and inserts rows into a Supabase (PostgreSQL) table named after today's date.

Usage:
    pip install psycopg2-binary requests python-dotenv
    python pipeline.py

Environment variables (set these or fill in the CONFIG block below):
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD, SQL_URL
"""

import os
import re
import csv
import io
import logging
import datetime
from zoneinfo import ZoneInfo
import requests
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv

load_dotenv()

# ---------------------------------------------------------------------------
# CONFIG — edit here or set as environment variables
# ---------------------------------------------------------------------------
CONFIG = {
    "sql_url":     os.getenv("SQL_URL",     "https://example.com/path/to/x_world.sql"),
    "db_host":     os.getenv("DB_HOST",     "aws-0-us-east-1.pooler.supabase.com"),
    "db_port":     os.getenv("DB_PORT",     "5432"),
    "db_name":     os.getenv("DB_NAME",     "postgres"),
    "db_user":     os.getenv("DB_USER",     "postgres.xxxx"),
    "db_password": os.getenv("DB_PASSWORD", "your-password"),
}

# Exact column names as they appear in the database (order must match the SQL dump)
COLUMNS = [
    "ID",
    "X",
    "Y",
    "Tribe",
    "Village ID",
    "Village name",
    "Player ID",
    "Player name",
    "Alliance ID",
    "Alliance Tag",
    "Population",
    "Region",
    "Capital",
    "City",
    "Harbor",
    "Victory points",
]

def q(col: str) -> str:
    """Double-quote a column name for safe use in SQL (handles spaces/mixed case)."""
    return f'"{col}"'

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Step 1: Fetch the .sql file from the URL
# ---------------------------------------------------------------------------
def fetch_sql(url: str) -> str:
    log.info(f"Fetching SQL from: {url}")
    response = requests.get(url, timeout=60)
    response.raise_for_status()
    response.encoding = "utf-8"
    log.info(f"Fetched {len(response.text):,} characters")
    return response.text


# ---------------------------------------------------------------------------
# Step 2: Parse INSERT statements into a list of tuples
# ---------------------------------------------------------------------------
INSERT_RE = re.compile(
    r"INSERT INTO [`\"]?x_world[`\"]? VALUES \((.+)\);",
    re.IGNORECASE,
)

def parse_rows(sql_text: str) -> list[tuple]:
    rows = []
    for line in sql_text.splitlines():
        line = line.strip()
        if not line:
            continue
        match = INSERT_RE.match(line)
        if not match:
            continue

        raw = match.group(1)

        parsed = next(csv.reader(io.StringIO(raw), quotechar="'"))

        cleaned = []
        for val in parsed:
            val = val.strip()
            if val.upper() == "NULL":
                cleaned.append(None)
            elif val.upper() == "TRUE":
                cleaned.append(True)
            elif val.upper() == "FALSE":
                cleaned.append(False)
            else:
                if val.startswith("'") and val.endswith("'"):
                    val = val[1:-1]
                cleaned.append(val)

        rows.append(tuple(cleaned))

    log.info(f"Parsed {len(rows):,} rows")
    return rows


# ---------------------------------------------------------------------------
# Step 3: Create the table for today
# ---------------------------------------------------------------------------
def table_exists(cursor, table_name: str) -> bool:
    cursor.execute(
        "SELECT 1 FROM information_schema.tables WHERE table_name = %s",
        (table_name,),
    )
    return cursor.fetchone() is not None


def create_table(cursor, table_name: str):
    log.info(f"Creating table {table_name}...")
    cursor.execute(f"""
        CREATE TABLE {table_name} (
            "ID"             BIGINT,
            "X"              BIGINT,
            "Y"              BIGINT,
            "Tribe"          BIGINT,
            "Village ID"     BIGINT,
            "Village name"   TEXT,
            "Player ID"      BIGINT,
            "Player name"    TEXT,
            "Alliance ID"    BIGINT,
            "Alliance Tag"   TEXT,
            "Population"     BIGINT,
            "Region"         TEXT,
            "Capital"        BOOLEAN,
            "City"           TEXT,
            "Harbor"         TEXT,
            "Victory points" TEXT
        );
    """)


# ---------------------------------------------------------------------------
# Step 4: Bulk insert rows
# ---------------------------------------------------------------------------
def insert_rows(cursor, table_name: str, rows: list[tuple]):
    if not rows:
        log.warning("No rows to insert.")
        return

    col_list = ", ".join(q(c) for c in COLUMNS)

    sql = f"""
        INSERT INTO {table_name} ({col_list})
        VALUES %s;
    """

    execute_values(cursor, sql, rows, page_size=1000)
    log.info(f"Inserted {len(rows):,} rows into {table_name}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def run():
    # 1. Fetch
    sql_text = fetch_sql(CONFIG["sql_url"])

    # 2. Parse
    rows = parse_rows(sql_text)
    if not rows:
        log.error("No rows parsed — check the URL or file format.")
        return

    # 3. Build table name from today's date (e.g. "eu9_2026_03_17")
    game_world = os.getenv("GAME_WORLD", "eu9")
    today = datetime.datetime.now(ZoneInfo("Europe/London")).date()
    table_name = f"{game_world}_{today.strftime('%Y_%m_%d')}"
    log.info(f"Target table: {table_name}")

    # 4. Connect to DB
    log.info("Connecting to database...")
    conn = psycopg2.connect(
        host=CONFIG["db_host"],
        port=CONFIG["db_port"],
        dbname=CONFIG["db_name"],
        user=CONFIG["db_user"],
        password=CONFIG["db_password"],
        sslmode="require",
        connect_timeout=10,
    )

    try:
        with conn:
            with conn.cursor() as cur:
                if table_exists(cur, table_name):
                    log.info(f"Table {table_name} already exists — snapshot already captured today, skipping.")
                    return
                create_table(cur, table_name)
                insert_rows(cur, table_name, rows)
        log.info("Pipeline complete")
    finally:
        conn.close()


if __name__ == "__main__":
    run()
