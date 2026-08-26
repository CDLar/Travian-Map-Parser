"""
x_world Daily Sync Pipeline
============================
Fetches a MySQL-style .sql dump from a URL, parses INSERT statements,
and upserts rows into village_latest, village_ownership_changes, and village_inactive tables.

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
import random
import time
import datetime
from urllib.parse import urlparse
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
# Grant the anon (publishable) key read access. This project has RLS enabled
# by default on new tables, so without an explicit policy every table we
# create here is invisible to the Chrome extension's client-side queries.
# ---------------------------------------------------------------------------
def grant_anon_read(cursor, table: str):
    cursor.execute(sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(sql.Identifier(table)))
    cursor.execute(sql.SQL("DROP POLICY IF EXISTS \"Allow anon read\" ON {}").format(sql.Identifier(table)))
    cursor.execute(sql.SQL("CREATE POLICY \"Allow anon read\" ON {} FOR SELECT TO anon USING (true)").format(sql.Identifier(table)))


# ---------------------------------------------------------------------------
# One-time migration for tables created before change_date existed on
# village_ownership_changes (old schema: PRIMARY KEY (village_id) only,
# truncated and replaced every run). Old rows carry no date, so they're
# dropped rather than backfilled.
# ---------------------------------------------------------------------------
def _ensure_changes_table_schema(cursor, changes_table: str):
    cursor.execute(
        "SELECT 1 FROM information_schema.columns WHERE table_name = %s AND column_name = 'change_date'",
        (changes_table,),
    )
    if cursor.fetchone():
        return
    log.info(f"Migrating {changes_table} to per-day schema")
    cursor.execute(sql.SQL("DELETE FROM {}").format(sql.Identifier(changes_table)))
    cursor.execute(sql.SQL("ALTER TABLE {} ADD COLUMN change_date DATE NOT NULL DEFAULT CURRENT_DATE").format(sql.Identifier(changes_table)))
    cursor.execute(sql.SQL("ALTER TABLE {} ALTER COLUMN change_date DROP DEFAULT").format(sql.Identifier(changes_table)))
    cursor.execute(sql.SQL("ALTER TABLE {} DROP CONSTRAINT IF EXISTS {}").format(
        sql.Identifier(changes_table), sql.Identifier(f"{changes_table}_pkey")
    ))
    cursor.execute(sql.SQL("ALTER TABLE {} ADD PRIMARY KEY (village_id, change_date)").format(sql.Identifier(changes_table)))


# ---------------------------------------------------------------------------
# Step 3: Ensure tables exist
# ---------------------------------------------------------------------------
def create_tables_if_not_exist(cursor, game_world: str):
    latest_table  = f"village_latest_{game_world}"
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
    changes_table = f"village_ownership_changes_{game_world}"
    cursor.execute(sql.SQL("""
        CREATE TABLE IF NOT EXISTS {} (
            village_id       TEXT NOT NULL,
            change_date      DATE NOT NULL,
            village_name     TEXT,
            x                INTEGER,
            y                INTEGER,
            old_player_id    TEXT,
            old_player_name  TEXT,
            new_player_id    TEXT,
            new_player_name  TEXT,
            old_alliance_tag TEXT,
            new_alliance_tag TEXT,
            PRIMARY KEY (village_id, change_date)
        )
    """).format(sql.Identifier(changes_table)))
    _ensure_changes_table_schema(cursor, changes_table)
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

    grant_anon_read(cursor, latest_table)
    grant_anon_read(cursor, changes_table)
    grant_anon_read(cursor, inactive_table)
    log.info(f"Tables verified/created for {game_world}")


# ---------------------------------------------------------------------------
# Step 3b: Registry of known worlds — shared with the Travian-Timer extension
# so it can populate a server switcher without duplicating worlds.json there.
# ---------------------------------------------------------------------------
def create_known_worlds_table_if_not_exist(cursor):
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS known_worlds (
            code           TEXT PRIMARY KEY,
            base_url       TEXT NOT NULL,
            display_name   TEXT NOT NULL,
            speed          INTEGER NOT NULL DEFAULT 1,
            tribe_set      INTEGER NOT NULL DEFAULT 3,
            last_synced_at TIMESTAMPTZ
        )
    """)
    # ADD COLUMN IF NOT EXISTS so the table created before speed/tribe_set
    # existed picks them up without a manual migration.
    cursor.execute("ALTER TABLE known_worlds ADD COLUMN IF NOT EXISTS speed INTEGER NOT NULL DEFAULT 1")
    cursor.execute("ALTER TABLE known_worlds ADD COLUMN IF NOT EXISTS tribe_set INTEGER NOT NULL DEFAULT 3")
    grant_anon_read(cursor, "known_worlds")


def upsert_known_world(cursor, game_world: str, sql_url: str, world_label: str | None, speed: int):
    parsed = urlparse(sql_url)
    base_url = f"{parsed.scheme}://{parsed.netloc}"
    display_name = world_label or game_world

    cursor.execute("""
        INSERT INTO known_worlds (code, base_url, display_name, speed, last_synced_at)
        VALUES (%s, %s, %s, %s, now())
        ON CONFLICT (code) DO UPDATE SET
            base_url       = EXCLUDED.base_url,
            display_name   = EXCLUDED.display_name,
            speed          = EXCLUDED.speed,
            last_synced_at = EXCLUDED.last_synced_at
    """, (game_world, base_url, display_name, speed))
    log.info(f"Registered known world: {game_world} -> {base_url} ({display_name}, x{speed})")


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
            village_id, today, r[5], r[1], r[2],
            old_player, old_name,
            new_player, r[7],
            old_tag, r[9],
        ))

    # Drop anything left over from a previous day so the table only ever
    # reflects today's changes; same-day reruns upsert instead of wiping
    # earlier detections in this run (old_player/old_name/old_tag are left
    # untouched on conflict so they still show the day's original owner).
    cursor.execute(
        sql.SQL("DELETE FROM {} WHERE change_date != %s").format(sql.Identifier(changes_table)),
        (today,)
    )
    if change_rows:
        stmt = sql.SQL("""
            INSERT INTO {} (
                village_id, change_date, village_name, x, y,
                old_player_id, old_player_name,
                new_player_id, new_player_name,
                old_alliance_tag, new_alliance_tag
            )
            VALUES %s
            ON CONFLICT (village_id, change_date) DO UPDATE SET
                village_name     = EXCLUDED.village_name,
                x                = EXCLUDED.x,
                y                = EXCLUDED.y,
                new_player_id    = EXCLUDED.new_player_id,
                new_player_name  = EXCLUDED.new_player_name,
                new_alliance_tag = EXCLUDED.new_alliance_tag
        """).format(sql.Identifier(changes_table))
        execute_values(cursor, stmt, change_rows, page_size=1000)

    log.info(f"Recorded {len(change_rows)} ownership change(s) for {game_world} on {today}")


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
# Step 6: Upsert village_inactive with player-level days_since_growth counter
# days_since_growth is shared across all villages of a player: it only
# increments when every one of that player's villages stagnated that day.
# ---------------------------------------------------------------------------
def upsert_village_inactive(cursor, game_world: str, rows: list[tuple]):
    table = f"village_inactive_{game_world}"

    # Fetch current state so we can compare populations and carry forward counters
    cursor.execute(
        sql.SQL("SELECT village_id, player_id, population, days_since_growth FROM {}").format(
            sql.Identifier(table)
        )
    )
    current = {row[0]: (row[1], row[2], row[3]) for row in cursor.fetchall()}

    # Build player -> current days counter (max across villages handles the
    # transition from the old per-village tracking on first run)
    player_current_days: dict[str, int] = {}
    for vid, (pid, pop, days) in current.items():
        if days is not None:
            player_current_days[pid] = max(player_current_days.get(pid, 0), days)

    # A player is "growing" (counter resets to 0) if any of their villages
    # increased in population or changed hands today
    growing_players: set[str] = set()
    for r in rows:
        village_id = r[4]
        player_id  = r[6]
        if village_id in current:
            old_pid, old_pop, _ = current[village_id]
            new_pop = int(r[10]) if r[10] is not None else 0
            old_pop = old_pop if old_pop is not None else 0
            if new_pop > old_pop or old_pid != player_id:
                growing_players.add(player_id)

    # Compute one counter value per player
    player_new_days: dict[str, int] = {}
    for r in rows:
        pid = r[6]
        if pid not in player_new_days:
            if pid in growing_players or pid not in player_current_days:
                player_new_days[pid] = 0
            else:
                player_new_days[pid] = player_current_days[pid] + 1

    insert_rows = [
        (r[4], r[1], r[2], r[3], r[5], r[6], r[7], r[8], r[9], r[10], r[12], player_new_days[r[6]])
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
            days_since_growth = EXCLUDED.days_since_growth
    """).format(table=sql.Identifier(table))
    execute_values(cursor, stmt, insert_rows, page_size=1000)

    today_ids = [r[4] for r in rows]
    cursor.execute(
        sql.SQL("DELETE FROM {} WHERE village_id != ALL(%s)").format(sql.Identifier(table)),
        (today_ids,)
    )
    log.info(f"Upserted {len(insert_rows):,} rows into {table}, removed {cursor.rowcount} departed villages")


# ---------------------------------------------------------------------------
# DB connect with retry — Supabase's pooler caps concurrent clients (e.g.
# session-mode pool_size 15), and this pipeline runs as one matrix job per
# world, all hitting that same cap around the same time. Back off and retry
# instead of failing the job outright when a slot isn't free yet.
# ---------------------------------------------------------------------------
DB_CONNECT_MAX_RETRIES = 6
DB_CONNECT_BASE_DELAY_SECONDS = 5

def connect_with_retry():
    last_exc = None
    for attempt in range(1, DB_CONNECT_MAX_RETRIES + 1):
        try:
            log.info(f"Connecting to database (attempt {attempt}/{DB_CONNECT_MAX_RETRIES})...")
            return psycopg2.connect(
                host=CONFIG["db_host"],
                port=CONFIG["db_port"],
                dbname=CONFIG["db_name"],
                user=CONFIG["db_user"],
                password=CONFIG["db_password"],
                sslmode="require",
                connect_timeout=10,
            )
        except psycopg2.OperationalError as exc:
            last_exc = exc
            if attempt < DB_CONNECT_MAX_RETRIES:
                wait = DB_CONNECT_BASE_DELAY_SECONDS * (2 ** (attempt - 1)) + random.uniform(0, 2)
                log.warning(f"DB connect failed: {exc}. Retrying in {wait:.1f}s")
                time.sleep(wait)
    raise last_exc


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
    world_label = os.getenv("WORLD_LABEL") or None
    world_speed = int(os.getenv("WORLD_SPEED", "1"))
    today = datetime.datetime.now(ZoneInfo("Europe/London")).date()
    log.info(f"Server: {game_world}, Date: {today}")

    # 4. Connect to DB
    conn = connect_with_retry()

    try:
        with conn:
            with conn.cursor() as cur:
                create_tables_if_not_exist(cur, game_world)
                create_known_worlds_table_if_not_exist(cur)
                detect_and_insert_ownership_changes(cur, game_world, today, rows)
                upsert_village_latest(cur, game_world, today, rows)
                upsert_village_inactive(cur, game_world, rows)
                upsert_known_world(cur, game_world, CONFIG["sql_url"], world_label, world_speed)
        log.info("Pipeline complete")
    finally:
        conn.close()


if __name__ == "__main__":
    run()
