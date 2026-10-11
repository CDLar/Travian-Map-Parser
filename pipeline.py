"""
x_world Daily Sync Pipeline
============================
Fetches a MySQL-style .sql dump from a URL, parses INSERT statements, and syncs
Postgres (Supabase) tables per game world:

    village_latest_<world>              current snapshot, one row per village
    village_population_history_<world>  daily per-player population total (retained N days)
    village_inactive_<world>            per-village row carrying its player's inactivity
                                        metrics computed over a rolling window

Inactivity model (windowed, per player, Natars excluded):
    net_change_7d  = sum(pop today) - sum(pop at earliest snapshot within the window)
    days_tracked   = distinct snapshot dates seen for the player in the window
    is_inactive    = net_change_7d <= 0 AND days_tracked >= MIN_TRACK_DAYS

Usage:
    pip install psycopg2-binary requests python-dotenv
    python pipeline.py                     # sync one world (env GAME_WORLD / SQL_URL / ...)
    python pipeline.py --bootstrap         # create tables + RLS policies for every world
    python pipeline.py --bootstrap --reset # additionally DROP+recreate the derived tables

Environment variables:
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD, SQL_URL, GAME_WORLD,
    WORLD_LABEL, WORLD_SPEED, WORLDS_JSON (inline JSON array for --bootstrap)
"""

import os
import re
import csv
import io
import json
import random
import time
import logging
import argparse
import datetime
from collections import defaultdict
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import requests
import psycopg2
from psycopg2 import sql
from dotenv import load_dotenv

from discover_worlds import LOCAL_GROUP, REGIONAL_DOMAINS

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

# Inactivity window / thresholds
WINDOW_DAYS            = 7    # look-back for net population change
HISTORY_RETENTION_DAYS = 7    # matches WINDOW_DAYS exactly: prune runs before recompute
                               # reads, so retention == window loses zero data (see run())
MIN_TRACK_DAYS         = 3    # need this many snapshots before flagging inactive

# Bad-dump guard: refuse to sync if today's row count collapsed vs the previous
# successful dump (known_worlds.last_row_count)
MIN_ROW_RATIO = 0.6

# Retry / timeout tuning
FETCH_MAX_RETRIES        = 3
FETCH_BASE_DELAY_SECONDS = 3
STEP_MAX_RETRIES         = 3
STEP_BASE_DELAY_SECONDS  = 3
DB_CONNECT_MAX_RETRIES   = 6
DB_CONNECT_BASE_DELAY_SECONDS = 5
STATEMENT_TIMEOUT = "300s"
LOCK_TIMEOUT      = "15s"

NATAR_PLAYER_ID = "1"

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
# Step 1: Fetch the .sql file from the URL (with retry/backoff)
# ---------------------------------------------------------------------------
def fetch_sql(url: str) -> str:
    last_exc: Exception | None = None
    for attempt in range(1, FETCH_MAX_RETRIES + 1):
        try:
            log.info(f"Fetching SQL from {url} (attempt {attempt}/{FETCH_MAX_RETRIES})")
            response = requests.get(url, timeout=60)
            response.raise_for_status()
            response.encoding = "utf-8"
            text = response.text
            log.info(f"Fetched {len(text):,} characters")
            return text
        except requests.RequestException as exc:
            last_exc = exc
            if attempt < FETCH_MAX_RETRIES:
                wait = FETCH_BASE_DELAY_SECONDS * (2 ** (attempt - 1)) + random.uniform(0, 2)
                log.warning(f"Fetch failed: {exc}. Retrying in {wait:.1f}s")
                time.sleep(wait)
    raise last_exc  # type: ignore[misc]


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
# Schema — DDL only. RLS/policy live in ensure_rls_policy (bootstrap path).
# The ensure_rls event trigger already enables RLS on every new table, so we
# never re-run ENABLE ROW LEVEL SECURITY / DROP POLICY on the hot path.
# ---------------------------------------------------------------------------
def ensure_schema(cur, game_world: str):
    """CREATE TABLE IF NOT EXISTS for one world's three tables. Cheap no-op when they exist."""
    latest = f"village_latest_{game_world}"
    cur.execute(sql.SQL("""
        CREATE TABLE IF NOT EXISTS {} (
            village_id    TEXT NOT NULL PRIMARY KEY,
            x INTEGER, y INTEGER, tribe INTEGER,
            village_name TEXT, player_id TEXT, player_name TEXT,
            alliance_id TEXT, alliance_tag TEXT,
            population INTEGER, region TEXT, is_capital BOOLEAN,
            snapshot_date DATE
        )
    """).format(sql.Identifier(latest)))

    hist = f"village_population_history_{game_world}"
    cur.execute(sql.SQL("""
        CREATE TABLE IF NOT EXISTS {} (
            player_id     TEXT NOT NULL,
            snapshot_date DATE NOT NULL,
            population    INTEGER,
            PRIMARY KEY (player_id, snapshot_date)
        )
    """).format(sql.Identifier(hist)))
    cur.execute(sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {} (snapshot_date)").format(
        sql.Identifier(f"{hist}_date_idx"), sql.Identifier(hist)))

    inactive = f"village_inactive_{game_world}"
    cur.execute(sql.SQL("""
        CREATE TABLE IF NOT EXISTS {} (
            village_id        TEXT NOT NULL PRIMARY KEY,
            x INTEGER, y INTEGER, tribe INTEGER,
            village_name TEXT, player_id TEXT, player_name TEXT,
            alliance_id TEXT, alliance_tag TEXT,
            population INTEGER, is_capital BOOLEAN,
            days_since_growth INTEGER NOT NULL DEFAULT 0,
            net_change_7d     INTEGER,
            days_tracked      INTEGER NOT NULL DEFAULT 0,
            last_growth_date  DATE,
            is_inactive       BOOLEAN NOT NULL DEFAULT FALSE
        )
    """).format(sql.Identifier(inactive)))
    cur.execute(sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {} (is_inactive)").format(
        sql.Identifier(f"{inactive}_inactive_idx"), sql.Identifier(inactive)))


def ensure_rls_policy(cur, table: str):
    """Enable RLS (if somehow off) and add the anon read policy — only when missing."""
    cur.execute("SELECT to_regclass(%s)", (f"public.{table}",))
    if cur.fetchone()[0] is None:
        return
    cur.execute("SELECT relrowsecurity FROM pg_class WHERE oid = to_regclass(%s)", (f"public.{table}",))
    row = cur.fetchone()
    if row and not row[0]:
        cur.execute(sql.SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(sql.Identifier(table)))
    cur.execute(
        "SELECT 1 FROM pg_policies WHERE schemaname='public' AND tablename=%s AND policyname=%s",
        (table, "Allow anon read"),
    )
    if not cur.fetchone():
        cur.execute(sql.SQL(
            'CREATE POLICY "Allow anon read" ON {} FOR SELECT TO anon USING (true)'
        ).format(sql.Identifier(table)))
        log.info(f"  + anon read policy on {table}")


def _domain_of(code: str) -> str:
    """World codes are '<domain><number>' (e.g. 'europe12' -> 'europe')."""
    m = re.match(r"^[a-z]+", code)
    return m.group(0) if m else code


def _group_of(code: str) -> str:
    """The discovery group a world code belongs to: its regional domain, or
    'local' for national servers ('cz1', 'pt20', ...) — mirrors
    discover_worlds.group_of, which is what DOMAINS selects by."""
    domain = _domain_of(code)
    return domain if domain in REGIONAL_DOMAINS else LOCAL_GROUP


def _compute_stale_codes(existing_codes: set[str], current_codes: set[str],
                          scoped_domains: set[str] | None) -> set[str]:
    """Pure: which existing world codes should be dropped.

    scoped_domains=None means an unscoped/full run — any existing code not
    in current_codes is stale. When scoped_domains is given (a domain-scoped
    run, e.g. only 'international' was just discovered), a code outside
    those domains is never touched, since this run has no visibility into
    whether it's actually still active."""
    candidates = existing_codes
    if scoped_domains is not None:
        candidates = {c for c in existing_codes if _group_of(c) in scoped_domains}
    return {c for c in candidates if c not in current_codes}


def cleanup_stale_worlds(cur, current_codes: set[str], scoped_domains: set[str] | None = None):
    """Drop per-world tables + known_worlds row for any world no longer in
    the current discovery list, so retired worlds don't accumulate forever.
    scoped_domains restricts consideration to a subset of domains (see
    _compute_stale_codes) — required for domain-scoped/staggered runs."""
    prefixes = ("village_latest", "village_population_history", "village_inactive")
    existing: set[str] = set()
    for pref in prefixes:
        cur.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename LIKE %s",
            (f"{pref}_%",),
        )
        for (tablename,) in cur.fetchall():
            existing.add(tablename[len(pref) + 1:])
    cur.execute("SELECT code FROM known_worlds")
    for (code,) in cur.fetchall():
        existing.add(code)

    stale = _compute_stale_codes(existing, current_codes, scoped_domains)

    for code in sorted(stale):
        for pref in prefixes:
            cur.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(
                sql.Identifier(f"{pref}_{code}")))
        cur.execute("DELETE FROM known_worlds WHERE code = %s", (code,))
        log.info(f"  [cleanup] dropped stale world: {code}")
    if not stale:
        log.info("  [cleanup] no stale worlds found")


def tune_autovacuum(cur, game_world: str):
    """Lower the dead-tuple threshold on the daily-rewritten tables so autovacuum
    cleans up in small frequent passes instead of one large catch-up sweep."""
    for pref in ("village_latest", "village_inactive"):
        cur.execute(sql.SQL(
            "ALTER TABLE {} SET (autovacuum_vacuum_scale_factor = 0.05, "
            "autovacuum_analyze_scale_factor = 0.05)"
        ).format(sql.Identifier(f"{pref}_{game_world}")))


def ensure_known_worlds(cur):
    cur.execute("""
        CREATE TABLE IF NOT EXISTS known_worlds (
            code TEXT PRIMARY KEY, base_url TEXT NOT NULL, display_name TEXT NOT NULL,
            speed INTEGER NOT NULL DEFAULT 1, tribe_set INTEGER NOT NULL DEFAULT 3,
            last_synced_at TIMESTAMPTZ
        )
    """)
    cur.execute("ALTER TABLE known_worlds ADD COLUMN IF NOT EXISTS speed INTEGER NOT NULL DEFAULT 1")
    cur.execute("ALTER TABLE known_worlds ADD COLUMN IF NOT EXISTS tribe_set INTEGER NOT NULL DEFAULT 3")
    cur.execute("ALTER TABLE known_worlds ADD COLUMN IF NOT EXISTS last_row_count INTEGER")
    ensure_rls_policy(cur, "known_worlds")


def upsert_known_world(cur, game_world: str, sql_url: str, world_label: str | None, speed: int,
                       row_count: int):
    ensure_known_worlds(cur)
    parsed = urlparse(sql_url)
    base_url = f"{parsed.scheme}://{parsed.netloc}"
    display_name = world_label or game_world
    cur.execute("""
        INSERT INTO known_worlds (code, base_url, display_name, speed, last_synced_at, last_row_count)
        VALUES (%s, %s, %s, %s, now(), %s)
        ON CONFLICT (code) DO UPDATE SET
            base_url = EXCLUDED.base_url,
            display_name = EXCLUDED.display_name,
            speed = EXCLUDED.speed,
            last_synced_at = EXCLUDED.last_synced_at,
            last_row_count = EXCLUDED.last_row_count
    """, (game_world, base_url, display_name, speed, row_count))
    log.info(f"known_worlds: {game_world} -> {base_url} ({display_name}, x{speed}, {row_count:,} rows)")


# ---------------------------------------------------------------------------
# Bulk-load helper: COPY rows into an all-text TEMP stage table. One stable
# query text per target instead of thousands of unique literal statements.
# ---------------------------------------------------------------------------
def _stage_copy(cur, stage: str, columns: list[str], rows: list[tuple]):
    cur.execute(sql.SQL("CREATE TEMP TABLE {} ({}) ON COMMIT DROP").format(
        sql.Identifier(stage),
        sql.SQL(", ").join(sql.SQL("{} text").format(sql.Identifier(c)) for c in columns),
    ))
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    for row in rows:
        writer.writerow(["" if v is None else v for v in row])
    buf.seek(0)
    copy_stmt = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT csv)").format(
        sql.Identifier(stage),
        sql.SQL(", ").join(sql.Identifier(c) for c in columns),
    ).as_string(cur)
    cur.copy_expert(copy_stmt, buf)


# ---------------------------------------------------------------------------
# Step 3: village_latest
# ---------------------------------------------------------------------------
def upsert_village_latest(cur, game_world: str, today: datetime.date, rows: list[tuple]):
    table = f"village_latest_{game_world}"
    cols = ["village_id", "x", "y", "tribe", "village_name", "player_id", "player_name",
            "alliance_id", "alliance_tag", "population", "region", "is_capital", "snapshot_date"]
    staged = [
        (r[4], r[1], r[2], r[3], r[5], r[6], r[7], r[8], r[9], r[10], r[11], r[12], today.isoformat())
        for r in rows
    ]
    _stage_copy(cur, "_stg_latest", cols, staged)
    cur.execute(sql.SQL("""
        INSERT INTO {tbl} AS t (village_id, x, y, tribe, village_name, player_id, player_name,
                           alliance_id, alliance_tag, population, region, is_capital, snapshot_date)
        SELECT village_id,
               nullif(x,'')::int, nullif(y,'')::int, nullif(tribe,'')::int,
               village_name, player_id, player_name, alliance_id, alliance_tag,
               nullif(population,'')::int, region, nullif(is_capital,'')::boolean,
               nullif(snapshot_date,'')::date
        FROM _stg_latest
        ON CONFLICT (village_id) DO UPDATE SET
            x=EXCLUDED.x, y=EXCLUDED.y, tribe=EXCLUDED.tribe,
            village_name=EXCLUDED.village_name, player_id=EXCLUDED.player_id,
            player_name=EXCLUDED.player_name, alliance_id=EXCLUDED.alliance_id,
            alliance_tag=EXCLUDED.alliance_tag, population=EXCLUDED.population,
            region=EXCLUDED.region, is_capital=EXCLUDED.is_capital,
            snapshot_date=EXCLUDED.snapshot_date
        WHERE (t.x, t.y, t.tribe, t.village_name, t.player_id, t.player_name,
               t.alliance_id, t.alliance_tag, t.population, t.region, t.is_capital)
              IS DISTINCT FROM
              (EXCLUDED.x, EXCLUDED.y, EXCLUDED.tribe, EXCLUDED.village_name, EXCLUDED.player_id,
               EXCLUDED.player_name, EXCLUDED.alliance_id, EXCLUDED.alliance_tag, EXCLUDED.population,
               EXCLUDED.region, EXCLUDED.is_capital)
    """).format(tbl=sql.Identifier(table)))
    written = cur.rowcount
    # Villages gone from today's dump (destroyed, deleted accounts) — without
    # this the table only grows and drifts away from the real map.
    cur.execute(sql.SQL("""
        DELETE FROM {tbl} d
        WHERE NOT EXISTS (SELECT 1 FROM _stg_latest s WHERE s.village_id = d.village_id)
    """).format(tbl=sql.Identifier(table)))
    departed = cur.rowcount
    log.info(f"village_latest_{game_world}: {written:,} written, "
             f"{len(staged) - written:,} unchanged-skipped (of {len(staged):,}), "
             f"pruned {departed} departed")


# ---------------------------------------------------------------------------
# Step 4: village_population_history — append today, prune beyond retention
# ---------------------------------------------------------------------------
def _aggregate_daily_totals(rows: list[tuple]) -> dict[str, int]:
    """Sum village population per player_id. Villages with no player_id
    (unowned) are skipped — player_id is the history table's PRIMARY KEY and
    can't be NULL."""
    totals: dict[str, int] = defaultdict(int)
    for r in rows:
        pid = r[6]
        if pid is None:
            continue
        totals[pid] += int(r[10] or 0)
    return totals


def upsert_population_history(cur, game_world: str, today: datetime.date, rows: list[tuple]):
    table = f"village_population_history_{game_world}"
    cols = ["player_id", "snapshot_date", "population"]
    totals = _aggregate_daily_totals(rows)
    staged = [(pid, today.isoformat(), total) for pid, total in totals.items()]
    _stage_copy(cur, "_stg_hist", cols, staged)
    cur.execute(sql.SQL("""
        INSERT INTO {tbl} (player_id, snapshot_date, population)
        SELECT player_id, nullif(snapshot_date,'')::date, nullif(population,'')::int
        FROM _stg_hist
        ON CONFLICT (player_id, snapshot_date) DO UPDATE SET
            population = EXCLUDED.population
    """).format(tbl=sql.Identifier(table)))
    cutoff = (today - datetime.timedelta(days=HISTORY_RETENTION_DAYS)).isoformat()
    cur.execute(
        sql.SQL("DELETE FROM {} WHERE snapshot_date < %s").format(sql.Identifier(table)),
        (cutoff,),
    )
    log.info(f"village_population_history_{game_world}: +{len(staged):,} player-days, "
             f"pruned {cur.rowcount} older than {cutoff}")


# ---------------------------------------------------------------------------
# Step 5: recompute village_inactive from the population-history window
# ---------------------------------------------------------------------------
def compute_inactivity(player_totals: dict, today: datetime.date,
                       window_days: int, min_track_days: int) -> dict:
    """Pure. player_totals: {player_id: [(snapshot_date, total_pop), ...]}.

    Returns {player_id: {net_change, days_tracked, last_growth_date,
                         days_since_growth, is_inactive}}.
    """
    cutoff = today - datetime.timedelta(days=window_days)
    out: dict = {}
    for pid, series in player_totals.items():
        if pid == NATAR_PLAYER_ID or pid is None:
            continue
        pts = sorted((d, int(p)) for d, p in series if d >= cutoff)
        if not pts:
            continue
        baseline_date, baseline_total = pts[0]
        current_total = pts[-1][1]
        days_tracked = len(pts)
        net_change = current_total - baseline_total

        last_growth_date = None
        prev_total = None
        for d, p in pts:
            if prev_total is not None and p > prev_total:
                last_growth_date = d
            prev_total = p

        if last_growth_date is not None:
            days_since_growth = (today - last_growth_date).days
        else:
            days_since_growth = (pts[-1][0] - baseline_date).days

        out[pid] = {
            "net_change": net_change,
            "days_tracked": days_tracked,
            "last_growth_date": last_growth_date,
            "days_since_growth": days_since_growth,
            "is_inactive": net_change <= 0 and days_tracked >= min_track_days,
        }
    return out


def recompute_village_inactive(cur, game_world: str, today: datetime.date, rows: list[tuple]):
    hist_table     = f"village_population_history_{game_world}"
    inactive_table = f"village_inactive_{game_world}"
    cutoff = (today - datetime.timedelta(days=WINDOW_DAYS)).isoformat()

    cur.execute(sql.SQL("""
        SELECT player_id, snapshot_date, COALESCE(population, 0)::bigint
        FROM {}
        WHERE snapshot_date >= %s AND player_id <> %s
    """).format(sql.Identifier(hist_table)), (cutoff, NATAR_PLAYER_ID))
    player_totals: dict = defaultdict(list)
    for pid, d, total in cur.fetchall():
        player_totals[pid].append((d, int(total)))

    metrics = compute_inactivity(player_totals, today, WINDOW_DAYS, MIN_TRACK_DAYS)

    cols = ["village_id", "x", "y", "tribe", "village_name", "player_id", "player_name",
            "alliance_id", "alliance_tag", "population", "is_capital",
            "days_since_growth", "net_change_7d", "days_tracked", "last_growth_date", "is_inactive"]
    staged = []
    for r in rows:
        m = metrics.get(r[6])
        if m is None:
            dsg, ncd, dtk, lgd, inact = 0, "", 0, "", False
        else:
            dsg = m["days_since_growth"]
            ncd = m["net_change"]
            dtk = m["days_tracked"]
            lgd = m["last_growth_date"].isoformat() if m["last_growth_date"] else ""
            inact = m["is_inactive"]
        staged.append((r[4], r[1], r[2], r[3], r[5], r[6], r[7], r[8], r[9], r[10], r[12],
                       dsg, ncd, dtk, lgd, inact))

    _stage_copy(cur, "_stg_inactive", cols, staged)
    cur.execute(sql.SQL("""
        INSERT INTO {tbl} AS t (village_id, x, y, tribe, village_name, player_id, player_name,
            alliance_id, alliance_tag, population, is_capital,
            days_since_growth, net_change_7d, days_tracked, last_growth_date, is_inactive)
        SELECT village_id,
               nullif(x,'')::int, nullif(y,'')::int, nullif(tribe,'')::int,
               village_name, player_id, player_name, alliance_id, alliance_tag,
               nullif(population,'')::int, nullif(is_capital,'')::boolean,
               nullif(days_since_growth,'')::int, nullif(net_change_7d,'')::int,
               nullif(days_tracked,'')::int, nullif(last_growth_date,'')::date,
               nullif(is_inactive,'')::boolean
        FROM _stg_inactive
        ON CONFLICT (village_id) DO UPDATE SET
            x=EXCLUDED.x, y=EXCLUDED.y, tribe=EXCLUDED.tribe,
            village_name=EXCLUDED.village_name, player_id=EXCLUDED.player_id,
            player_name=EXCLUDED.player_name, alliance_id=EXCLUDED.alliance_id,
            alliance_tag=EXCLUDED.alliance_tag, population=EXCLUDED.population,
            is_capital=EXCLUDED.is_capital, days_since_growth=EXCLUDED.days_since_growth,
            net_change_7d=EXCLUDED.net_change_7d, days_tracked=EXCLUDED.days_tracked,
            last_growth_date=EXCLUDED.last_growth_date, is_inactive=EXCLUDED.is_inactive
        WHERE (t.x, t.y, t.tribe, t.village_name, t.player_id, t.player_name,
               t.alliance_id, t.alliance_tag, t.population, t.is_capital,
               t.days_since_growth, t.net_change_7d, t.days_tracked, t.last_growth_date, t.is_inactive)
              IS DISTINCT FROM
              (EXCLUDED.x, EXCLUDED.y, EXCLUDED.tribe, EXCLUDED.village_name, EXCLUDED.player_id,
               EXCLUDED.player_name, EXCLUDED.alliance_id, EXCLUDED.alliance_tag, EXCLUDED.population,
               EXCLUDED.is_capital, EXCLUDED.days_since_growth, EXCLUDED.net_change_7d,
               EXCLUDED.days_tracked, EXCLUDED.last_growth_date, EXCLUDED.is_inactive)
    """).format(tbl=sql.Identifier(inactive_table)))
    written = cur.rowcount
    cur.execute(sql.SQL("""
        DELETE FROM {tbl} d
        WHERE NOT EXISTS (SELECT 1 FROM _stg_inactive s WHERE s.village_id = d.village_id)
    """).format(tbl=sql.Identifier(inactive_table)))
    departed = cur.rowcount
    n_inactive = sum(1 for s in staged if s[-1])
    log.info(f"village_inactive_{game_world}: {len(staged):,} villages, "
             f"{written:,} written, {len(staged) - written:,} unchanged-skipped, "
             f"{n_inactive:,} flagged inactive, pruned {departed} departed")


# ---------------------------------------------------------------------------
# Bad-dump guard
# ---------------------------------------------------------------------------
def purge_natar_rows(cur, game_world: str):
    """Natar (NPC) villages are never real players — remove any rows written
    before this exclusion existed. Cheap no-op once the tables are clean."""
    for pref in ("village_latest", "village_population_history", "village_inactive"):
        table = f"{pref}_{game_world}"
        cur.execute(sql.SQL("DELETE FROM {} WHERE player_id = %s").format(
            sql.Identifier(table)), (NATAR_PLAYER_ID,))
        if cur.rowcount:
            log.info(f"  purged {cur.rowcount} leftover Natar rows from {table}")


def _should_abort_short_dump(n_today: int, baseline: int | None, ratio: float = MIN_ROW_RATIO) -> bool:
    """baseline is the previous successful dump's row count; None/0 = no baseline yet."""
    return bool(baseline) and n_today < ratio * baseline


def _assert_dump_sane(conn, game_world: str, n_today: int):
    """Compare against the last dump's size, not village_latest's row count —
    the table count can lag the dump and would lock a world out permanently."""
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.known_worlds')")
        if cur.fetchone()[0] is None:
            conn.rollback()
            return
        cur.execute("SELECT last_row_count FROM known_worlds WHERE code = %s", (game_world,))
        row = cur.fetchone()
    conn.rollback()
    baseline = row[0] if row else None
    if _should_abort_short_dump(n_today, baseline):
        raise SystemExit(
            f"ABORT {game_world}: parsed {n_today:,} rows but the last dump had {baseline:,} "
            f"(< {MIN_ROW_RATIO:.0%}); refusing to sync a likely-truncated dump."
        )


# ---------------------------------------------------------------------------
# DB connect / session config / per-step retry
# ---------------------------------------------------------------------------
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


def _configure_session(conn):
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(f"SET statement_timeout = '{STATEMENT_TIMEOUT}'")
        cur.execute(f"SET lock_timeout = '{LOCK_TIMEOUT}'")
        cur.execute("SET idle_in_transaction_session_timeout = '120s'")
    conn.autocommit = False


def run_step(name: str, conn, fn):
    """Run one write step in its own transaction, committing on success.
    Retries transient DB errors (timeouts, dropped connections); returns the
    (possibly reconnected) connection."""
    for attempt in range(1, STEP_MAX_RETRIES + 1):
        try:
            with conn.cursor() as cur:
                fn(cur)
            conn.commit()
            return conn
        except (psycopg2.OperationalError, psycopg2.InterfaceError) as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            if attempt >= STEP_MAX_RETRIES:
                log.error(f"Step '{name}' failed after {attempt} attempts: {exc}")
                raise
            wait = STEP_BASE_DELAY_SECONDS * (2 ** (attempt - 1)) + random.uniform(0, 2)
            log.warning(f"Step '{name}' attempt {attempt} failed ({exc}); retrying in {wait:.1f}s")
            time.sleep(wait)
            if conn.closed:
                conn = connect_with_retry()
                _configure_session(conn)
    return conn


# ---------------------------------------------------------------------------
# Bootstrap — one-time / pre-sync: tables + RLS policies for every world
# ---------------------------------------------------------------------------
def _load_worlds() -> list[dict]:
    raw = os.getenv("WORLDS_JSON")
    if raw:
        return json.loads(raw)
    here = os.path.dirname(os.path.abspath(__file__))
    for fname in ("worlds.discovered.json", "worlds.json"):
        path = os.path.join(here, fname)
        if os.path.exists(path) and os.path.getsize(path) > 0:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
    raise SystemExit("ABORT: no WORLDS_JSON env var and no worlds.json on disk")


def bootstrap(reset: bool):
    worlds = _load_worlds()
    domains_raw = os.getenv("DOMAINS", "").strip()
    scoped_domains = {d.strip() for d in domains_raw.split(",") if d.strip()} or None
    log.info(f"Bootstrap: {len(worlds)} worlds (reset={reset}, domains={scoped_domains or 'all'})")
    conn = connect_with_retry()
    _configure_session(conn)
    conn.autocommit = True  # each DDL commits immediately — no long-held locks
    try:
        with conn.cursor() as cur:
            ensure_known_worlds(cur)
            # Only a list discovered this run proves a world has ended — the
            # committed worlds.json fallback can predate newer worlds, which
            # cleanup would then mistake for stale and drop.
            if os.getenv("WORLDS_SOURCE") == "discovered":
                cleanup_stale_worlds(cur, {w["name"] for w in worlds}, scoped_domains)
            else:
                log.warning("  [cleanup] skipped: world list is not from a fresh discovery "
                            f"(WORLDS_SOURCE={os.getenv('WORLDS_SOURCE') or 'unset'})")
            for w in worlds:
                gw = w["name"]
                if reset:
                    for pref in ("village_inactive", "village_population_history"):
                        cur.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(
                            sql.Identifier(f"{pref}_{gw}")))
                    log.info(f"  [reset] dropped village_inactive_{gw}, village_population_history_{gw}")
                ensure_schema(cur, gw)
                for pref in ("village_latest", "village_population_history", "village_inactive"):
                    ensure_rls_policy(cur, f"{pref}_{gw}")
                tune_autovacuum(cur, gw)
        log.info(f"Bootstrap complete for {len(worlds)} worlds")
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def _parse_args():
    p = argparse.ArgumentParser(description="x_world daily sync pipeline")
    p.add_argument("--bootstrap", action="store_true",
                   help="create tables + RLS policies for every world, then exit")
    p.add_argument("--reset", action="store_true",
                   help="with --bootstrap: DROP+recreate village_inactive / population_history")
    return p.parse_args()


def run():
    args = _parse_args()
    if args.bootstrap:
        bootstrap(reset=args.reset)
        return

    sql_text = fetch_sql(CONFIG["sql_url"])
    rows = parse_rows(sql_text)
    if not rows:
        raise SystemExit("ABORT: no rows parsed — check the URL or file format.")

    n_before = len(rows)
    rows = [r for r in rows if r[6] != NATAR_PLAYER_ID]
    log.info(f"Filtered out {n_before - len(rows):,} Natar villages ({len(rows):,} remain)")

    game_world  = os.getenv("GAME_WORLD", "eu9")
    world_label = os.getenv("WORLD_LABEL") or None
    world_speed = int(os.getenv("WORLD_SPEED", "1"))
    today = datetime.datetime.now(ZoneInfo("Europe/London")).date()
    log.info(f"World: {game_world}  Date: {today}  Rows: {len(rows):,}")

    conn = connect_with_retry()
    _configure_session(conn)
    try:
        conn = run_step("ensure_schema", conn,
                        lambda cur: ensure_schema(cur, game_world))
        conn = run_step("purge_natars", conn,
                        lambda cur: purge_natar_rows(cur, game_world))
        _assert_dump_sane(conn, game_world, len(rows))
        conn = run_step("village_latest", conn,
                        lambda cur: upsert_village_latest(cur, game_world, today, rows))
        conn = run_step("population_history", conn,
                        lambda cur: upsert_population_history(cur, game_world, today, rows))
        conn = run_step("village_inactive", conn,
                        lambda cur: recompute_village_inactive(cur, game_world, today, rows))
        conn = run_step("known_worlds", conn,
                        lambda cur: upsert_known_world(cur, game_world, CONFIG["sql_url"], world_label, world_speed,
                                                       len(rows)))
        log.info(f"Pipeline complete for {game_world}")
    finally:
        try:
            conn.close()
        except Exception:
            pass


if __name__ == "__main__":
    run()
