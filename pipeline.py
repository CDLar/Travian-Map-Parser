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
    python pipeline.py --report            # write this Actions run's report from sync_runs

Environment variables:
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD, SQL_URL, GAME_WORLD,
    WORLD_LABEL, WORLD_SPEED, WORLD_GROUP, WORLD_TYPE, WORLD_START,
    WORLDS_JSON (inline JSON array for --bootstrap / --report),
    WORLDS_SOURCE ("discovered" enables stale-world cleanup and restart
    detection), DOMAINS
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
from dataclasses import asdict, dataclass, field
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import requests
import psycopg2
from psycopg2 import sql
from dotenv import load_dotenv

from discover_worlds import group_of_code
from reporting import (annotate, current_step, format_run_report, install_log_context,
                       problem_worlds, set_log_context, write_step_summary)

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
MIN_ROW_RATIO    = 0.6
GUARD_WARN_RATIO = 0.8    # passes, but flagged — catches a slow slide toward the abort line
# A real, lasting shrink (e.g. Travian deleting never-played accounts about a week
# into a new world) would otherwise abort forever, since the baseline only moves on
# success. Accept today's size once this many prior guard-aborted dumps since the
# last success agree with it to within REBASELINE_SPREAD.
REBASELINE_CONFIRM_RUNS = 2
REBASELINE_SPREAD       = 0.10

# Pruning more than this share of village_latest in one sync is flagged
PRUNE_WARN_RATIO = 0.10

SYNC_RUNS_RETENTION_DAYS = 90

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
install_log_context()
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(ctx)s%(message)s",
)
log = logging.getLogger("pipeline")

# Retries absorbed during this sync (fetch, DB connect, steps) — reported in sync_runs
_retries = 0


def _note_retry():
    global _retries
    _retries += 1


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
                _note_retry()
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


def _group_of(code: str, recorded: str | None = None) -> str:
    """The discovery group a world belongs to — the same grouping DOMAINS
    selects by and worlds.json is merged by. `recorded` is the group stored in
    known_worlds; only a world without one falls back to a guess from its
    code, which can't tell special worlds ('international15' is RoG) apart."""
    return recorded or group_of_code(code)


def _compute_stale_codes(existing: dict[str, str | None], current_codes: set[str],
                          scoped_domains: set[str] | None) -> set[str]:
    """Pure: which existing world codes should be dropped. `existing` maps each
    code with tables or a known_worlds row to its recorded group (None if none).

    scoped_domains=None means an unscoped/full run — any existing code not
    in current_codes is stale. When scoped_domains is given (a domain-scoped
    run, e.g. only 'international' was just discovered), a world outside
    those groups is never touched, since this run has no visibility into
    whether it's actually still active."""
    candidates = set(existing)
    if scoped_domains is not None:
        candidates = {c for c, g in existing.items() if _group_of(c, g) in scoped_domains}
    return {c for c in candidates if c not in current_codes}


def _is_restart(recorded_start: int | None, discovered_start: int | None) -> bool:
    """Pure. True when a code now names a different world than the one synced
    so far: Travian reuses codes (each RoG season, say), and a new world has a
    new start time. Unknown on either side is never a restart."""
    return (recorded_start is not None and discovered_start is not None
            and recorded_start != discovered_start)


WORLD_TABLE_PREFIXES = ("village_latest", "village_population_history", "village_inactive")


def drop_world(cur, code: str):
    """Delete a world's tables and its known_worlds row (and with it the guard baseline)."""
    for pref in WORLD_TABLE_PREFIXES:
        cur.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(
            sql.Identifier(f"{pref}_{code}")))
    cur.execute("DELETE FROM known_worlds WHERE code = %s", (code,))


def cleanup_stale_worlds(cur, current_codes: set[str], scoped_domains: set[str] | None = None):
    """Drop per-world tables + known_worlds row for any world no longer in
    the current discovery list, so retired worlds don't accumulate forever.
    scoped_domains restricts consideration to a subset of domains (see
    _compute_stale_codes) — required for domain-scoped/staggered runs."""
    existing: dict[str, str | None] = {}
    for pref in WORLD_TABLE_PREFIXES:
        cur.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename LIKE %s",
            (f"{pref}_%",),
        )
        for (tablename,) in cur.fetchall():
            existing.setdefault(tablename[len(pref) + 1:], None)
    cur.execute("SELECT code, world_group FROM known_worlds")
    for code, group in cur.fetchall():
        existing[code] = group

    stale = _compute_stale_codes(existing, current_codes, scoped_domains)

    for code in sorted(stale):
        drop_world(cur, code)
        annotate("notice", f"Dropped ended world {code}",
                 f"{code} is no longer in discovery; its tables and known_worlds row were deleted")
    if not stale:
        log.info("  [cleanup] no stale worlds found")
    return stale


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
    # Discovery group ('special' can't be read off the code), lobby type, and the
    # lobby start time (unix) — a change of start means the code was reused.
    cur.execute("ALTER TABLE known_worlds ADD COLUMN IF NOT EXISTS world_group TEXT")
    cur.execute("ALTER TABLE known_worlds ADD COLUMN IF NOT EXISTS world_type TEXT")
    cur.execute("ALTER TABLE known_worlds ADD COLUMN IF NOT EXISTS started_at BIGINT")
    ensure_rls_policy(cur, "known_worlds")


def upsert_known_world(cur, game_world: str, sql_url: str, world_label: str | None, speed: int,
                       row_count: int, world_group: str | None = None,
                       world_type: str | None = None, started_at: int | None = None):
    """started_at is only ever filled in, never changed: a different start is
    a restart, which bootstrap handles (it trusts only a fresh discovery)."""
    ensure_known_worlds(cur)
    parsed = urlparse(sql_url)
    base_url = f"{parsed.scheme}://{parsed.netloc}"
    display_name = world_label or game_world
    cur.execute("""
        INSERT INTO known_worlds (code, base_url, display_name, speed, last_synced_at, last_row_count,
                                  world_group, world_type, started_at)
        VALUES (%s, %s, %s, %s, now(), %s, %s, %s, %s)
        ON CONFLICT (code) DO UPDATE SET
            base_url = EXCLUDED.base_url,
            display_name = EXCLUDED.display_name,
            speed = EXCLUDED.speed,
            last_synced_at = EXCLUDED.last_synced_at,
            last_row_count = EXCLUDED.last_row_count,
            world_group = COALESCE(EXCLUDED.world_group, known_worlds.world_group),
            world_type = COALESCE(EXCLUDED.world_type, known_worlds.world_type),
            started_at = COALESCE(known_worlds.started_at, EXCLUDED.started_at)
    """, (game_world, base_url, display_name, speed, row_count, world_group, world_type, started_at))
    log.info(f"known_worlds: {game_world} -> {base_url} ({display_name}, x{speed}, {row_count:,} rows)")


# ---------------------------------------------------------------------------
# sync_runs — one row per world per sync attempt (plus 'dropped' rows from
# cleanup). The audit trail behind the run report; no anon read policy, so
# it stays private unless one is added.
# ---------------------------------------------------------------------------
@dataclass
class SyncReport:
    world: str
    run_id: str | None = None
    run_attempt: int | None = None
    domains: str | None = None
    status: str = "failed"          # ok | aborted | failed | dropped
    reason: str | None = None
    failed_step: str | None = None
    warnings: list[str] = field(default_factory=list)
    started_at: datetime.datetime | None = None
    finished_at: datetime.datetime | None = None
    duration_ms: int | None = None
    rows_parsed: int | None = None
    natars_filtered: int | None = None
    rows_kept: int | None = None
    baseline: int | None = None
    ratio: float | None = None
    latest_written: int | None = None
    latest_skipped: int | None = None
    latest_pruned: int | None = None
    history_players: int | None = None
    history_pruned: int | None = None
    inactive_flagged: int | None = None
    inactive_pruned: int | None = None
    retries: int | None = None

    def absorb(self, counts: dict | None):
        for k, v in (counts or {}).items():
            setattr(self, k, v)

    def as_row(self) -> dict:
        row = asdict(self)
        row["warnings"] = "; ".join(self.warnings) or None
        return row


def _run_identity() -> dict:
    attempt = os.getenv("GITHUB_RUN_ATTEMPT")
    return {
        "run_id": os.getenv("GITHUB_RUN_ID"),
        "run_attempt": int(attempt) if attempt else None,
        "domains": os.getenv("DOMAINS") or None,
    }


def ensure_sync_runs(cur):
    cur.execute("""
        CREATE TABLE IF NOT EXISTS sync_runs (
            id               BIGSERIAL PRIMARY KEY,
            run_id           TEXT,
            run_attempt      INTEGER,
            world            TEXT NOT NULL,
            domains          TEXT,
            status           TEXT NOT NULL,
            reason           TEXT,
            failed_step      TEXT,
            warnings         TEXT,
            started_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
            finished_at      TIMESTAMPTZ,
            duration_ms      INTEGER,
            rows_parsed      INTEGER,
            natars_filtered  INTEGER,
            rows_kept        INTEGER,
            baseline         INTEGER,
            ratio            REAL,
            latest_written   INTEGER,
            latest_skipped   INTEGER,
            latest_pruned    INTEGER,
            history_players  INTEGER,
            history_pruned   INTEGER,
            inactive_flagged INTEGER,
            inactive_pruned  INTEGER,
            retries          INTEGER
        )
    """)
    cur.execute("CREATE INDEX IF NOT EXISTS sync_runs_world_idx ON sync_runs (world, started_at DESC)")
    cur.execute("CREATE INDEX IF NOT EXISTS sync_runs_run_idx ON sync_runs (run_id)")
    cur.execute("DELETE FROM sync_runs WHERE started_at < now() - make_interval(days => %s)",
                (SYNC_RUNS_RETENTION_DAYS,))
    if cur.rowcount:
        log.info(f"  sync_runs: pruned {cur.rowcount} rows older than {SYNC_RUNS_RETENTION_DAYS} days")


def insert_sync_run(cur, report: SyncReport):
    row = report.as_row()
    cols = list(row)
    cur.execute(
        sql.SQL("INSERT INTO sync_runs ({}) VALUES ({})").format(
            sql.SQL(", ").join(sql.Identifier(c) for c in cols),
            sql.SQL(", ").join(sql.Placeholder() * len(cols)),
        ),
        [row[c] for c in cols],
    )


def _record_sync_run(conn, report: SyncReport):
    """Best effort: a reporting failure is flagged but never fails the sync itself.
    Returns the connection used (a fresh one if the sync's own was unusable)."""
    last_exc = None
    for fresh in (False, True):  # the sync's connection may be the thing that broke
        try:
            if fresh or conn is None or conn.closed:
                conn = connect_with_retry(max_retries=2)
                _configure_session(conn)
            conn.rollback()
            with conn.cursor() as cur:
                insert_sync_run(cur, report)
            conn.commit()
            log.info(f"sync_runs: recorded status={report.status}")
            return conn
        except Exception as exc:
            last_exc = exc
    annotate("warning", f"{report.world}: sync_runs not recorded",
             f"{type(last_exc).__name__}: {str(last_exc).strip()}")
    return conn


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
    return {"latest_written": written, "latest_skipped": len(staged) - written,
            "latest_pruned": departed}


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
    return {"history_players": len(staged), "history_pruned": cur.rowcount}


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
    return {"inactive_flagged": n_inactive, "inactive_pruned": departed}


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


class DumpRejected(Exception):
    """A safeguard refused today's dump; nothing was written."""


def _guard_verdict(n_today: int, baseline: int | None) -> tuple[str, float | None]:
    """Pure. baseline is the previous successful dump's row count (None/0 = none yet).
    Returns (verdict, ratio): 'no-baseline', 'ok', 'warn' or 'abort'."""
    if not baseline:
        return "no-baseline", None
    ratio = n_today / baseline
    if ratio < MIN_ROW_RATIO:
        return "abort", ratio
    if ratio < GUARD_WARN_RATIO:
        return "warn", ratio
    return "ok", ratio


def _rebaseline_confirmed(n_today: int, recent_aborted: list[int]) -> bool:
    """Pure. recent_aborted: rows_kept of this world's most recent guard aborts since
    its last successful sync (newest first). True when there are enough of them and
    they, with today, sit within REBASELINE_SPREAD of each other: a stable new size
    is real, while truncated dumps don't land on the same count day after day."""
    if len(recent_aborted) < REBASELINE_CONFIRM_RUNS:
        return False
    sizes = recent_aborted[:REBASELINE_CONFIRM_RUNS] + [n_today]
    return min(sizes) > 0 and min(sizes) / max(sizes) >= 1 - REBASELINE_SPREAD


def _read_recent_guard_aborts(conn, game_world: str) -> list[int]:
    """rows_kept of guard aborts recorded since the world's last successful sync, newest first."""
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.sync_runs'), to_regclass('public.known_worlds')")
        if None in cur.fetchone():
            conn.rollback()
            return []
        cur.execute("""
            SELECT s.rows_kept FROM sync_runs s
            WHERE s.world = %s AND s.status = 'aborted' AND s.failed_step = 'guard'
              AND s.rows_kept IS NOT NULL
              AND s.started_at > COALESCE((SELECT last_synced_at FROM known_worlds WHERE code = %s),
                                          '-infinity')
            ORDER BY s.started_at DESC LIMIT %s
        """, (game_world, game_world, REBASELINE_CONFIRM_RUNS))
        rows = [r[0] for r in cur.fetchall()]
    conn.rollback()
    return rows


def _prune_is_unusual(pruned: int, kept: int, had_baseline: bool) -> bool:
    """Pure. A world's first tracked sync clears accumulated rows, so only flag
    once there's a baseline."""
    return had_baseline and pruned > PRUNE_WARN_RATIO * (kept + pruned)


def _read_baseline(conn, game_world: str) -> int | None:
    """The last successful dump's size. Compared against instead of village_latest's
    row count — the table count can lag the dump and would lock a world out permanently."""
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.known_worlds')")
        if cur.fetchone()[0] is None:
            conn.rollback()
            return None
        cur.execute("SELECT last_row_count FROM known_worlds WHERE code = %s", (game_world,))
        row = cur.fetchone()
    conn.rollback()
    return row[0] if row else None


# ---------------------------------------------------------------------------
# DB connect / session config / per-step retry
# ---------------------------------------------------------------------------
def connect_with_retry(max_retries: int = DB_CONNECT_MAX_RETRIES):
    last_exc = None
    for attempt in range(1, max_retries + 1):
        try:
            log.info(f"Connecting to database (attempt {attempt}/{max_retries})...")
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
            if attempt < max_retries:
                wait = DB_CONNECT_BASE_DELAY_SECONDS * (2 ** (attempt - 1)) + random.uniform(0, 2)
                log.warning(f"DB connect failed: {exc}. Retrying in {wait:.1f}s")
                _note_retry()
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
    set_log_context(step=name)
    started = time.monotonic()
    for attempt in range(1, STEP_MAX_RETRIES + 1):
        try:
            with conn.cursor() as cur:
                fn(cur)
            conn.commit()
            log.info(f"step done in {time.monotonic() - started:.1f}s")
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
            _note_retry()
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


def reset_restarted_worlds(cur, worlds: list[dict]) -> list[str]:
    """Drop the data of every world whose code now names a new world (see
    _is_restart), so it starts over instead of tripping the size guard and
    mixing two worlds' history. Also records group, type and start time on
    known_worlds rows that lack them. Only for a freshly discovered list: a
    stale worlds.json could carry an old start and wipe a live world."""
    cur.execute("SELECT code, started_at FROM known_worlds")
    recorded = dict(cur.fetchall())
    restarted = []
    for w in worlds:
        code, start = w["name"], w.get("start")
        if _is_restart(recorded.get(code), start):
            drop_world(cur, code)
            restarted.append(code)
            annotate("notice", f"Reset restarted world {code}",
                     f"{code} started again (start {recorded[code]} -> {start}); "
                     "its old tables and known_worlds row were deleted")
        elif code in recorded:
            cur.execute("""
                UPDATE known_worlds SET
                    world_group = COALESCE(%s, world_group),
                    world_type = COALESCE(%s, world_type),
                    started_at = COALESCE(started_at, %s)
                WHERE code = %s
            """, (w.get("group"), w.get("type"), start, code))
    return restarted


def bootstrap(reset: bool):
    set_log_context(world="bootstrap")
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
            ensure_sync_runs(cur)
            # Only a list discovered this run proves a world has ended — the
            # committed worlds.json fallback can predate newer worlds, which
            # cleanup would then mistake for stale and drop.
            source = os.getenv("WORLDS_SOURCE")
            if source == "discovered":
                stale = cleanup_stale_worlds(cur, {w["name"] for w in worlds}, scoped_domains)
                now = datetime.datetime.now(datetime.timezone.utc)
                for code in sorted(stale):
                    insert_sync_run(cur, SyncReport(
                        world=code, status="dropped", started_at=now, finished_at=now,
                        reason="no longer in discovery; tables dropped", **_run_identity()))
                restarted = reset_restarted_worlds(cur, worlds)
                for code in restarted:
                    insert_sync_run(cur, SyncReport(
                        world=code, status="dropped", started_at=now, finished_at=now,
                        reason="code reused by a new world (start time changed); data reset",
                        **_run_identity()))
            else:
                annotate("warning", "Stale-world cleanup skipped",
                         f"world list is not from a fresh discovery (WORLDS_SOURCE={source or 'unset'}); "
                         "no world tables were dropped and restarts were not checked")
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
# Run report — one summary table for the whole Actions run
# ---------------------------------------------------------------------------
def report_run():
    set_log_context(world="report")
    run_id = os.getenv("GITHUB_RUN_ID")
    if not run_id:
        raise SystemExit("ABORT: --report needs GITHUB_RUN_ID (it reports on one Actions run)")
    expected = [w["name"] for w in json.loads(os.getenv("WORLDS_JSON") or "[]")]
    conn = connect_with_retry()
    try:
        with conn.cursor() as cur:
            # Latest attempt per world, so a re-run of failed jobs shows the outcome
            cur.execute("""
                SELECT DISTINCT ON (world) *
                FROM sync_runs WHERE run_id = %s
                ORDER BY world, started_at DESC
            """, (run_id,))
            names = [d[0] for d in cur.description]
            rows = [dict(zip(names, r)) for r in cur.fetchall()]
    finally:
        conn.close()

    write_step_summary(format_run_report(
        rows, expected, source=os.getenv("WORLDS_SOURCE"), domains=os.getenv("DOMAINS"),
        run_id=run_id, attempt=os.getenv("GITHUB_RUN_ATTEMPT")))
    bad, missing = problem_worlds([r for r in rows if r["status"] != "dropped"], expected)
    if bad or missing:
        annotate("error", f"{len(bad) + len(missing)} world(s) did not sync",
                 ", ".join(bad + missing) + " — see the run summary")
    else:
        log.info(f"All {len(expected)} worlds synced")


# ---------------------------------------------------------------------------
# Sync one world
# ---------------------------------------------------------------------------
def sync_world():
    global _retries
    _retries = 0
    game_world  = os.getenv("GAME_WORLD", "eu9")
    world_label = os.getenv("WORLD_LABEL") or None
    world_speed = int(os.getenv("WORLD_SPEED", "1"))
    world_group = os.getenv("WORLD_GROUP") or None
    world_type  = os.getenv("WORLD_TYPE") or None
    # A start time from the committed fallback list may be stale: only record a fresh one
    world_start = (int(os.environ["WORLD_START"])
                   if os.getenv("WORLD_START") and os.getenv("WORLDS_SOURCE") == "discovered" else None)
    today = datetime.datetime.now(ZoneInfo("Europe/London")).date()
    set_log_context(world=game_world)

    report = SyncReport(world=game_world,
                        started_at=datetime.datetime.now(datetime.timezone.utc),
                        **_run_identity())
    started = time.monotonic()
    conn = None
    try:
        set_log_context(step="fetch")
        sql_text = fetch_sql(CONFIG["sql_url"])
        set_log_context(step="parse")
        rows = parse_rows(sql_text)
        report.rows_parsed = len(rows)
        if not rows:
            raise DumpRejected("no rows parsed — check the URL or file format")

        rows = [r for r in rows if r[6] != NATAR_PLAYER_ID]
        report.natars_filtered = report.rows_parsed - len(rows)
        report.rows_kept = len(rows)
        log.info(f"Filtered out {report.natars_filtered:,} Natar villages ({len(rows):,} remain)")
        log.info(f"World: {game_world}  Date: {today}  Rows: {len(rows):,}")

        set_log_context(step="connect")
        conn = connect_with_retry()
        _configure_session(conn)
        conn = run_step("ensure_schema", conn,
                        lambda cur: ensure_schema(cur, game_world))
        conn = run_step("purge_natars", conn,
                        lambda cur: purge_natar_rows(cur, game_world))

        set_log_context(step="guard")
        report.baseline = _read_baseline(conn, game_world)
        verdict, report.ratio = _guard_verdict(len(rows), report.baseline)
        if verdict == "no-baseline":
            log.info(f"guard: {len(rows):,} rows, no previous dump recorded → first tracked sync, not checked")
        else:
            log.info(f"guard: {len(rows):,} rows vs last {report.baseline:,} ({report.ratio:.1%}) → {verdict}")
        if verdict == "abort":
            recent = _read_recent_guard_aborts(conn, game_world)
            if _rebaseline_confirmed(len(rows), recent):
                msg = (f"dump is {report.ratio:.1%} of last sync ({len(rows):,} vs {report.baseline:,}), "
                       f"but the previous {len(recent)} rejected dumps were the same size "
                       f"({', '.join(f'{n:,}' for n in recent)}) — accepting {len(rows):,} as the new baseline")
                log.info(f"guard: {msg}")
                report.warnings.append(msg)
                annotate("warning", f"{game_world}: guard rebaselined", msg)
                verdict = "rebaseline"
        if verdict == "abort":
            raise DumpRejected(
                f"dump has {len(rows):,} rows vs {report.baseline:,} last sync ({report.ratio:.1%}, "
                f"abort below {MIN_ROW_RATIO:.0%}); likely truncated — nothing written")
        if verdict == "warn":
            msg = (f"dump is {report.ratio:.1%} of last sync ({len(rows):,} vs {report.baseline:,}); "
                   f"aborts below {MIN_ROW_RATIO:.0%}")
            report.warnings.append(msg)
            annotate("warning", f"{game_world}: dump size dropped", msg)

        conn = run_step("village_latest", conn,
                        lambda cur: report.absorb(upsert_village_latest(cur, game_world, today, rows)))
        if _prune_is_unusual(report.latest_pruned, len(rows), report.baseline is not None):
            msg = (f"pruned {report.latest_pruned:,} villages "
                   f"({report.latest_pruned / (len(rows) + report.latest_pruned):.1%} of the table) — "
                   f"real churn, or a partial dump that passed the guard")
            report.warnings.append(msg)
            annotate("warning", f"{game_world}: large prune", msg)
        conn = run_step("population_history", conn,
                        lambda cur: report.absorb(upsert_population_history(cur, game_world, today, rows)))
        conn = run_step("village_inactive", conn,
                        lambda cur: report.absorb(recompute_village_inactive(cur, game_world, today, rows)))
        conn = run_step("known_worlds", conn,
                        lambda cur: upsert_known_world(cur, game_world, CONFIG["sql_url"], world_label, world_speed,
                                                       len(rows), world_group, world_type, world_start))
        set_log_context(step=None)
        report.status = "ok"
        log.info(f"Pipeline complete for {game_world}")
    except DumpRejected as exc:
        report.status, report.reason, report.failed_step = "aborted", str(exc), current_step()
        annotate("error", f"{game_world}: sync aborted by safeguard", str(exc))
    except Exception as exc:
        report.status, report.failed_step = "failed", current_step()
        report.reason = f"{type(exc).__name__}: {str(exc).strip()}"
        log.exception(f"sync failed at step '{report.failed_step}'")
        counts = ", ".join(f"{k}={v:,}" for k, v in (("parsed", report.rows_parsed),
                                                     ("kept", report.rows_kept),
                                                     ("baseline", report.baseline)) if v is not None)
        annotate("error", f"{game_world}: sync failed at {report.failed_step}",
                 report.reason + (f" ({counts})" if counts else ""))
    finally:
        set_log_context(step="record")
        report.retries = _retries
        report.finished_at = datetime.datetime.now(datetime.timezone.utc)
        report.duration_ms = int((time.monotonic() - started) * 1000)
        conn = _record_sync_run(conn, report)
        set_log_context(step=None)
        try:
            if conn is not None:
                conn.close()
        except Exception:
            pass
    if report.status != "ok":
        raise SystemExit(1)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def _parse_args():
    p = argparse.ArgumentParser(description="x_world daily sync pipeline")
    p.add_argument("--bootstrap", action="store_true",
                   help="create tables + RLS policies for every world, then exit")
    p.add_argument("--reset", action="store_true",
                   help="with --bootstrap: DROP+recreate village_inactive / population_history")
    p.add_argument("--report", action="store_true",
                   help="write this Actions run's summary table from sync_runs, then exit")
    return p.parse_args()


def run():
    args = _parse_args()
    if args.bootstrap:
        bootstrap(reset=args.reset)
    elif args.report:
        report_run()
    else:
        sync_world()


if __name__ == "__main__":
    try:
        run()
    except Exception as exc:
        # sync_world reports its own failures; this catches bootstrap / report
        log.exception("pipeline crashed")
        annotate("error", "Pipeline crashed", f"{type(exc).__name__}: {exc}")
        raise SystemExit(1)
