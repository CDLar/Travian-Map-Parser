"""
x_world Daily Sync Pipeline
============================
Fetches a MySQL-style .sql dump from a URL, parses INSERT statements,
and upserts rows into village_latest, village_population_history, and village_ownership_changes tables.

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
from psycopg2 import sql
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
# Step 3: Ensure tables exist
# ---------------------------------------------------------------------------
def create_tables_if_not_exist(cursor, game_world: str):
    latest_table  = f"village_latest_{game_world}"
    history_table = f"village_population_history_{game_world}"
    cursor.execute(sql.SQL("""
        CREATE TABLE IF NOT EXISTS {} (
            village_id    TEXT    NOT NULL PRIMARY KEY,
            x             INTEGER,
            y             INTEGER,
            tribe         INTEGER,
            village_name  TEXT,
            player_id     TEXT,
            player_name   TEXT,
            alliance_id   TEXT,
            alliance_tag  TEXT,
            population    INTEGER,
            region        TEXT,
            is_capital    BOOLEAN,
            snapshot_date DATE
        )
    """).format(sql.Identifier(latest_table)))
    cursor.execute(sql.SQL("""
        CREATE TABLE IF NOT EXISTS {} (
            snapshot_date DATE NOT NULL,
            village_id    TEXT NOT NULL,
            population    INTEGER,
            PRIMARY KEY (snapshot_date, village_id)
        )
    """).format(sql.Identifier(history_table)))
    changes_table = f"village_ownership_changes_{game_world}"
    cursor.execute(sql.SQL("""
        CREATE TABLE IF NOT EXISTS {} (
            change_date      DATE NOT NULL,
            village_id       TEXT NOT NULL,
            village_name     TEXT,
            x                INTEGER,
            y                INTEGER,
            old_player_id    TEXT,
            old_player_name  TEXT,
            new_player_id    TEXT,
            new_player_name  TEXT,
            old_alliance_tag TEXT,
            new_alliance_tag TEXT,
            PRIMARY KEY (change_date, village_id)
        )
    """).format(sql.Identifier(changes_table)))
    inactive_table = f"village_inactive_{game_world}"
    cursor.execute(sql.SQL("""
        CREATE TABLE IF NOT EXISTS {} (
            village_id        TEXT    NOT NULL PRIMARY KEY,
            x                 INTEGER,
            y                 INTEGER,
            tribe             INTEGER,
            village_name      TEXT,
            player_id         TEXT,
            player_name       TEXT,
            alliance_id       TEXT,
            alliance_tag      TEXT,
            population        INTEGER,
            is_capital        BOOLEAN,
            days_since_growth INTEGER NOT NULL DEFAULT 0
        )
    """).format(sql.Identifier(inactive_table)))
    log.info(f"Tables verified/created for {game_world}")


# ---------------------------------------------------------------------------
# Step 4: Detect and record ownership changes
# ---------------------------------------------------------------------------
NATAR_PLAYER_ID = "1"

def detect_and_insert_ownership_changes(cursor, game_world: str, today: datetime.date, rows: list[tuple]):
    latest_table  = f"village_latest_{game_world}"
    changes_table = f"village_ownership_changes_{game_world}"

    cursor.execute(
        sql.SQL("SELECT village_id, player_id, player_name, alliance_tag FROM {}").format(
            sql.Identifier(latest_table)
        )
    )
    current = {row[0]: (row[1], row[2], row[3]) for row in cursor.fetchall()}

    change_rows = []
    for r in rows:
        village_id  = r[4]
        new_player  = r[6]
        if new_player == NATAR_PLAYER_ID or village_id not in current:
            continue
        old_player, old_name, old_tag = current[village_id]
        if old_player == NATAR_PLAYER_ID or old_player == new_player:
            continue
        change_rows.append((
            today, village_id, r[5], r[1], r[2],
            old_player, old_name,
            new_player, r[7],
            old_tag, r[9],
        ))

    if change_rows:
        stmt = sql.SQL("""
            INSERT INTO {} (
                change_date, village_id, village_name, x, y,
                old_player_id, old_player_name,
                new_player_id, new_player_name,
                old_alliance_tag, new_alliance_tag
            )
            VALUES %s
            ON CONFLICT DO NOTHING
        """).format(sql.Identifier(changes_table))
        execute_values(cursor, stmt, change_rows, page_size=1000)

    log.info(f"Recorded {len(change_rows)} ownership change(s) for {game_world}")


# ---------------------------------------------------------------------------
# Step 5: Upsert into village_latest
# ---------------------------------------------------------------------------
def upsert_village_latest(cursor, game_world: str, today: datetime.date, rows: list[tuple]):
    table = f"village_latest_{game_world}"
    insert_rows = [
        (r[4], r[1], r[2], r[3], r[5], r[6], r[7], r[8], r[9], r[10], r[11], r[12], today)
        for r in rows
    ]
    stmt = sql.SQL("""
        INSERT INTO {} (
            village_id, x, y, tribe, village_name, player_id, player_name,
            alliance_id, alliance_tag, population, region, is_capital, snapshot_date
        )
        VALUES %s
        ON CONFLICT (village_id) DO UPDATE SET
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
    """).format(sql.Identifier(table))
    execute_values(cursor, stmt, insert_rows, page_size=1000)
    log.info(f"Upserted {len(insert_rows):,} rows into {table}")


# ---------------------------------------------------------------------------
# Step 6: Insert population snapshot into history
# ---------------------------------------------------------------------------
def insert_population_history(cursor, game_world: str, today: datetime.date, rows: list[tuple]):
    table = f"village_population_history_{game_world}"
    history_rows = [(today, r[4], r[10]) for r in rows]
    stmt = sql.SQL("""
        INSERT INTO {} (snapshot_date, village_id, population)
        VALUES %s
        ON CONFLICT DO NOTHING
    """).format(sql.Identifier(table))
    execute_values(cursor, stmt, history_rows, page_size=1000)
    log.info(f"Inserted {len(history_rows):,} rows into {table}")


# ---------------------------------------------------------------------------
# Step 7: Upsert village_inactive with persistent days_since_growth counter
# ---------------------------------------------------------------------------
def upsert_village_inactive(cursor, game_world: str, rows: list[tuple]):
    table = f"village_inactive_{game_world}"

    insert_rows = [
        (r[4], r[1], r[2], r[3], r[5], r[6], r[7], r[8], r[9], r[10], r[12], 0)
        for r in rows
    ]

    stmt = sql.SQL("""
        INSERT INTO {table} (
            village_id, x, y, tribe, village_name, player_id, player_name,
            alliance_id, alliance_tag, population, is_capital, days_since_growth
        )
        VALUES %s
        ON CONFLICT (village_id) DO UPDATE SET
            x                 = EXCLUDED.x,
            y                 = EXCLUDED.y,
            tribe             = EXCLUDED.tribe,
            village_name      = EXCLUDED.village_name,
            player_id         = EXCLUDED.player_id,
            player_name       = EXCLUDED.player_name,
            alliance_id       = EXCLUDED.alliance_id,
            alliance_tag      = EXCLUDED.alliance_tag,
            population        = EXCLUDED.population,
            is_capital        = EXCLUDED.is_capital,
            days_since_growth = CASE
                WHEN EXCLUDED.player_id != {table}.player_id THEN 0
                WHEN EXCLUDED.population > {table}.population THEN 0
                ELSE {table}.days_since_growth + 1
            END
    """).format(table=sql.Identifier(table))
    execute_values(cursor, stmt, insert_rows, page_size=1000)

    today_ids = [r[4] for r in rows]
    cursor.execute(
        sql.SQL("DELETE FROM {} WHERE village_id != ALL(%s)").format(sql.Identifier(table)),
        (today_ids,)
    )
    log.info(f"Upserted {len(insert_rows):,} rows into {table}, removed {cursor.rowcount} departed villages")


# ---------------------------------------------------------------------------
# Step 8: Prune old history
# ---------------------------------------------------------------------------
def prune_old_history(cursor, game_world: str, today: datetime.date, retain_days: int = 7):
    table = f"village_population_history_{game_world}"
    cutoff = today - datetime.timedelta(days=retain_days)
    cursor.execute(
        sql.SQL("DELETE FROM {} WHERE snapshot_date < %s").format(sql.Identifier(table)),
        (cutoff,),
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
                create_tables_if_not_exist(cur, game_world)
                detect_and_insert_ownership_changes(cur, game_world, today, rows)
                upsert_village_latest(cur, game_world, today, rows)
                insert_population_history(cur, game_world, today, rows)
                upsert_village_inactive(cur, game_world, rows)
                prune_old_history(cur, game_world, today)
        log.info("Pipeline complete")
    finally:
        conn.close()


if __name__ == "__main__":
    run()
