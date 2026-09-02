-- One-time cleanup: remove the abandoned DB-side population/inactivity apparatus.
-- Its pg_cron jobs call functions that no longer exist (refresh_chiefed_villas,
-- log_daily_population_changes), it depends on per-day tables the pipeline no
-- longer creates, and it was only ever wired for a single world. The windowed
-- inactivity calc now lives in pipeline.py (village_population_history_<world>
-- -> village_inactive_<world>).
--
-- Run in the Supabase SQL editor. Safe to run more than once.

-- 1. Stop the broken scheduled jobs -------------------------------------------
--    (jobids from `SELECT jobid, schedule, command FROM cron.job`)
SELECT cron.unschedule(2);   -- 05 01 * * *  SELECT public.refresh_chiefed_villas(); + eu9_* cleanup
SELECT cron.unschedule(4);   -- 30 01 * * *  SELECT log_daily_population_changes();

-- 2. Drop the dead functions -------------------------------------------------
DROP FUNCTION IF EXISTS public.compute_daily_population_change(date);
DROP FUNCTION IF EXISTS public.get_village_population_changes();
DROP FUNCTION IF EXISTS public.sync_eu9_7_day_population_snapshot();
-- keep public.rls_auto_enable() — the ensure_rls event trigger still uses it.

-- 3. Drop the dead output tables -------------------------------------------------
DROP TABLE IF EXISTS public.village_population_changes;
DROP TABLE IF EXISTS public.eu9_7_day_population_snapshot;

-- 4. Drop leftover per-day raw dump tables (eu9_YYYY_MM_DD, am6_YYYY_MM_DD, ...)
DO $cleanup$
DECLARE
  r record;
BEGIN
  FOR r IN
    SELECT tablename
    FROM pg_catalog.pg_tables
    WHERE schemaname = 'public'
      AND tablename ~ '^[a-z0-9]+_\d{4}_\d{2}_\d{2}$'
  LOOP
    EXECUTE format('DROP TABLE IF EXISTS public.%I', r.tablename);
    RAISE NOTICE 'dropped stale per-day table %', r.tablename;
  END LOOP;
END
$cleanup$;

-- 5. After pipeline.py is deployed with the COPY-into-stage write style,
--    clear the literal-bloated statement stats (was ~3940/5000):
-- SELECT extensions.pg_stat_statements_reset();

-- 6. Drop the per-world ownership-change tables. The pipeline no longer
--    creates or writes village_ownership_changes_<world> — the feature was
--    dropped as not worth the write load.
DO $drop_ownership$
DECLARE
  r record;
BEGIN
  FOR r IN
    SELECT tablename
    FROM pg_catalog.pg_tables
    WHERE schemaname = 'public'
      AND tablename LIKE 'village_ownership_changes_%'
  LOOP
    EXECUTE format('DROP TABLE IF EXISTS public.%I', r.tablename);
    RAISE NOTICE 'dropped ownership table %', r.tablename;
  END LOOP;
END
$drop_ownership$;
