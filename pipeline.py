"""
x_world Daily Sync Pipeline
============================
Fetches a MySQL-style .sql dump from a URL, parses INSERT statements,
and upserts rows into village_latest and village_population_history tables.

Usage:
    pip install psycopg2-binary requests python-dotenv
    python pipeline.py

Environment variables:
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD, SQL_URL, GAME_WORLD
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

# Tuple index map for parsed rows (matches SQL dump column order):
# 0=ID, 1=X, 2=Y, 3=Tribe, 4=Village ID, 5=Village name,
# 6=Player ID, 7=Player name, 8=Alliance ID, 9=Alliance Tag,
# 10=Population, 11=Region, 12=Capital, 13=City, 14=Harbor, 15=Victory points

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
# Step 3: Upsert into village_latest
# ---------------------------------------------------------------------------
def upsert_village_latest(cursor, game_world: str, today: datetime.date, rows: list[tuple]):
    insert_rows = [
        (game_world, r[4], r[1], r[2], r[3], r[5], r[6], r[7], r[8], r[9], r[10], r[11], r[12], today)
        for r in rows
    ]
    sql = """
        INSERT INTO village_latest (
            server, village_id, x, y, tribe, village_name, player_id, player_name,
            alliance_id, alliance_tag, population, region, is_capital, snapshot_date
        )
        VALUES %s
        ON CONFLICT (server, village_id) DO UPDATE SET
            x             = EXCLUDED.x,
            y             = EXCLUDED.y,
            tribe         = EXCLUDED.tribe,
            village_name  = EXCLUDED.village_name,
            player_id     = EXCLUDED.player_id,
            player_name   = EXCLUDED.player_name,
            alliance_id   = EXCLUDED.alliance_id,
            alliance_tag  = EXCLUDED.alliance_tag,
            population    = EXCLUDED.population,
            region        = EXCLUDED.region,
            is_capital    = EXCLUDED.is_capital,
            snapshot_date = EXCLUDED.snapshot_date
    """
    execute_values(cursor, sql, insert_rows, page_size=1000)
    log.info(f"Upserted {len(insert_rows):,} rows into village_latest for {game_world}")


# ---------------------------------------------------------------------------
# Step 4: Insert population snapshot into history
# ---------------------------------------------------------------------------
def insert_population_history(cursor, game_world: str, today: datetime.date, rows: list[tuple]):
    history_rows = [(game_world, today, r[4], r[10]) for r in rows]
    sql = """
        INSERT INTO village_population_history (server, snapshot_date, village_id, population)
        VALUES %s
        ON CONFLICT DO NOTHING
    """
    execute_values(cursor, sql, history_rows, page_size=1000)
    log.info(f"Inserted {len(history_rows):,} rows into village_population_history for {game_world}")


# ---------------------------------------------------------------------------
# Step 5: Prune old history
# ---------------------------------------------------------------------------
def prune_old_history(cursor, game_world: str, today: datetime.date, retain_days: int = 14):
    cutoff = today - datetime.timedelta(days=retain_days)
    cursor.execute(
        "DELETE FROM village_population_history WHERE server = %s AND snapshot_date < %s",
        (game_world, cutoff),
    )
    log.info(f"Pruned history rows before {cutoff} for {game_world} (rowcount={cursor.rowcount})")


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

    # 3. Resolve server and date
    game_world = os.getenv("GAME_WORLD", "eu9")
    today = datetime.datetime.now(ZoneInfo("Europe/London")).date()
    log.info(f"Server: {game_world}, Date: {today}")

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
                upsert_village_latest(cur, game_world, today, rows)
                insert_population_history(cur, game_world, today, rows)
                prune_old_history(cur, game_world, today)
        log.info("Pipeline complete")
    finally:
        conn.close()


if __name__ == "__main__":
    run()
