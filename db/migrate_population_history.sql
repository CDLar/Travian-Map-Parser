-- One-time: migrate village_population_history_<world> from village-grain
-- (village_id, snapshot_date, population, player_id) to player-grain
-- (player_id, snapshot_date, population) — see pipeline.py's
-- _aggregate_daily_totals / ensure_schema. The only reader
-- (recompute_village_inactive) always summed population by player_id and
-- snapshot_date anyway, so nothing is lost by storing it pre-aggregated.
--
-- Run in the Supabase SQL editor. Safe to run more than once — already
-- migrated tables (no village_id column left) are skipped.
--
-- Old tables are kept as <name>__pre_migration for a rollback window; drop
-- them later (see the commented-out block at the bottom) once the new
-- village_inactive_<world> numbers look right.

DO $migrate_history$
DECLARE
  r record;
  new_name text;
  backup_name text;
BEGIN
  FOR r IN
    SELECT tablename
    FROM pg_catalog.pg_tables
    WHERE schemaname = 'public'
      AND tablename LIKE 'village_population_history_%'
      AND tablename NOT LIKE '%\_\_pre_migration'
  LOOP
    IF EXISTS (
      SELECT 1 FROM information_schema.columns
      WHERE table_schema = 'public' AND table_name = r.tablename
        AND column_name = 'village_id'
    ) THEN
      new_name := r.tablename || '__new';
      backup_name := r.tablename || '__pre_migration';

      EXECUTE format(
        'CREATE TABLE public.%I (
           player_id     TEXT NOT NULL,
           snapshot_date DATE NOT NULL,
           population    INTEGER,
           PRIMARY KEY (player_id, snapshot_date)
         )', new_name);
      EXECUTE format(
        'INSERT INTO public.%I (player_id, snapshot_date, population)
         SELECT player_id, snapshot_date, SUM(population)
         FROM public.%I
         WHERE player_id IS NOT NULL
         GROUP BY player_id, snapshot_date',
        new_name, r.tablename);
      EXECUTE format('ALTER TABLE public.%I RENAME TO %I', r.tablename, backup_name);
      EXECUTE format('ALTER TABLE public.%I RENAME TO %I', new_name, r.tablename);
      EXECUTE format('CREATE INDEX IF NOT EXISTS %I ON public.%I (snapshot_date)',
        r.tablename || '_date_idx', r.tablename);
      EXECUTE format('ALTER TABLE public.%I ENABLE ROW LEVEL SECURITY', r.tablename);
      EXECUTE format('CREATE POLICY "Allow anon read" ON public.%I FOR SELECT TO anon USING (true)', r.tablename);
      RAISE NOTICE 'migrated % to player-grain (backup: %)', r.tablename, backup_name;
    END IF;
  END LOOP;
END
$migrate_history$;

-- Once the new tables look correct (a few days later), drop the backups:
-- DO $drop_backups$
-- DECLARE r record;
-- BEGIN
--   FOR r IN SELECT tablename FROM pg_catalog.pg_tables
--            WHERE schemaname='public' AND tablename LIKE '%\_\_pre_migration'
--   LOOP
--     EXECUTE format('DROP TABLE public.%I', r.tablename);
--     RAISE NOTICE 'dropped %', r.tablename;
--   END LOOP;
-- END
-- $drop_backups$;
