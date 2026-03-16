"""
x_world Daily Sync Pipeline
============================
Fetches a MySQL-style .sql dump from a URL, parses INSERT statements,
and inserts rows tagged with today's date into a Supabase (PostgreSQL) table.
Each daily run stores a full snapshot; same-day re-runs are idempotent
(DO NOTHING on conflict).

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
import requests
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv

load_dotenv()  # loads .env into environment variables if present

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

# ---------------------------------------------------------------------------
# TABLE DEFINITION
# ---------------------------------------------------------------------------
TABLE_NAME = "eu9"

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
    "snapshot_date",   # appended in run() — not in the source dump
]

CONFLICT_KEYS = ["Village ID", "snapshot_date"]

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

        # Use csv.reader to correctly handle quoted strings with commas inside
        # quotechar="'" matches MySQL dump format (single-quoted strings)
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
                # Strip surrounding single quotes if present
                if val.startswith("'") and val.endswith("'"):
                    val = val[1:-1]
                cleaned.append(val)

        rows.append(tuple(cleaned))

    log.info(f"Parsed {len(rows):,} rows")
    return rows


# ---------------------------------------------------------------------------
# Step 3: Ensure the table exists (idempotent CREATE TABLE)
# ---------------------------------------------------------------------------
CREATE_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
    "ID"             BIGINT      NOT NULL,
    "X"              BIGINT,
    "Y"              BIGINT,
    "Tribe"          BIGINT,
    "Village ID"     BIGINT      NOT NULL,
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
    "Victory points" TEXT,
    "snapshot_date"  DATE        NOT NULL DEFAULT CURRENT_DATE,
    PRIMARY KEY ("Village ID", "snapshot_date")
);
"""

def ensure_table(cursor):
    log.info("Ensuring table exists...")
    cursor.execute(CREATE_TABLE_SQL)


# ---------------------------------------------------------------------------
# Step 4: Ensure materialized view exists and refresh it
# ---------------------------------------------------------------------------
CREATE_MATVIEW_SQL = f"""
CREATE MATERIALIZED VIEW IF NOT EXISTS eu9_stats AS
SELECT
    "Village ID",
    "Village name",
    "Player name",
    "Alliance Tag",
    "X",
    "Y",
    snapshot_date,
    "Population",
    LAG("Population") OVER (PARTITION BY "Village ID" ORDER BY snapshot_date) AS pop_prev_day,
    "Population" - LAG("Population") OVER (PARTITION BY "Village ID" ORDER BY snapshot_date) AS daily_change
FROM {TABLE_NAME}
WHERE snapshot_date >= CURRENT_DATE - INTERVAL '14 days';
"""

def prune_old_snapshots(cursor):
    cursor.execute(f"""
        DELETE FROM {TABLE_NAME}
        WHERE snapshot_date < CURRENT_DATE - INTERVAL '14 days';
    """)
    log.info(f"Pruned snapshots older than 14 days ({cursor.rowcount} rows deleted)")

def refresh_stats(cursor):
    log.info("Ensuring eu9_stats materialized view exists...")
    cursor.execute(CREATE_MATVIEW_SQL)
    log.info("Refreshing eu9_stats...")
    cursor.execute("REFRESH MATERIALIZED VIEW eu9_stats;")
    log.info("eu9_stats refreshed")


# ---------------------------------------------------------------------------
# Step 5: Bulk insert rows (idempotent — same-day re-runs skip duplicates)
# ---------------------------------------------------------------------------
def insert_rows(cursor, rows: list[tuple]):
    if not rows:
        log.warning("No rows to insert.")
        return

    col_list = ", ".join(q(c) for c in COLUMNS)

    sql = f"""
        INSERT INTO {TABLE_NAME} ({col_list})
        VALUES %s
        ON CONFLICT ("Village ID", "snapshot_date") DO NOTHING;
    """

    execute_values(cursor, sql, rows, page_size=1000)
    log.info(f"Inserted {len(rows):,} rows into {TABLE_NAME} (duplicates skipped)")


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

    # 3. Tag every row with today's date
    today = datetime.date.today()
    rows = [row + (today,) for row in rows]
    log.info(f"Snapshot date: {today}")

    # 4. Connect to DB
    log.info("Connecting to database...")
    conn = psycopg2.connect(
        host=CONFIG["db_host"],
        port=CONFIG["db_port"],
        dbname=CONFIG["db_name"],
        user=CONFIG["db_user"],
        password=CONFIG["db_password"],
        sslmode="require",       # Supabase requires SSL
        connect_timeout=10,
    )

    try:
        with conn:                      # auto-commit or rollback on exception
            with conn.cursor() as cur:
                ensure_table(cur)
                insert_rows(cur, rows)
                prune_old_snapshots(cur)
                refresh_stats(cur)
        log.info("Pipeline complete")
    finally:
        conn.close()


if __name__ == "__main__":
    run()
