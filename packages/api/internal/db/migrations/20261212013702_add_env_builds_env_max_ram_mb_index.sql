-- +goose NO TRANSACTION
-- +goose Up
SELECT set_config('genmigration.statement_timeout', current_setting('statement_timeout'), false);
SET statement_timeout = 0;
SELECT set_config('genmigration.lock_timeout', current_setting('lock_timeout'), false);
SET lock_timeout = 0;
-- +goose StatementBegin
DO $$
BEGIN
    IF (to_regclass('"public"."idx_env_builds_env_max_ram_mb_invalid"') IS NOT NULL OR EXISTS (SELECT FROM pg_catalog.pg_index WHERE indexrelid = to_regclass('"public"."idx_env_builds_env_max_ram_mb"') AND NOT indisvalid))
        AND EXISTS (
            SELECT FROM pg_catalog.pg_stat_progress_create_index
            WHERE datname = current_database() AND (relid = '"public"."env_builds"'::regclass OR relid IS NULL)
        ) THEN
        RAISE EXCEPTION 'an index build on % is running, which replacing an INVALID % would wait on; rerun once it finishes or is cancelled', '"public"."env_builds"', '"public"."idx_env_builds_env_max_ram_mb"';
    END IF;
END $$;
-- +goose StatementEnd
DROP INDEX CONCURRENTLY IF EXISTS "public"."idx_env_builds_env_max_ram_mb_invalid";
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_catalog.pg_index WHERE indexrelid = to_regclass('"public"."idx_env_builds_env_max_ram_mb"') AND NOT indisvalid) THEN
        ALTER INDEX "public"."idx_env_builds_env_max_ram_mb" RENAME TO "idx_env_builds_env_max_ram_mb_invalid";
    END IF;
END $$;
-- +goose StatementEnd
DROP INDEX CONCURRENTLY IF EXISTS "public"."idx_env_builds_env_max_ram_mb_invalid";
-- +goose StatementBegin
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_env_builds_env_max_ram_mb
    ON public.env_builds (env_id, created_at DESC)
    INCLUDE (max_ram_mb)
    WHERE max_ram_mb IS NOT NULL;
-- +goose StatementEnd
-- +goose StatementBegin
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_index WHERE indexrelid = to_regclass('"public"."idx_env_builds_env_max_ram_mb"') AND indisvalid) THEN
        RAISE EXCEPTION '% is not valid; rerun to replace it', '"public"."idx_env_builds_env_max_ram_mb"';
    END IF;
END $$;
-- +goose StatementEnd
-- Later migrations run on this session: restore its timeouts.
SELECT set_config('statement_timeout', current_setting('genmigration.statement_timeout'), false);
SELECT set_config('lock_timeout', current_setting('genmigration.lock_timeout'), false);

-- +goose Down
SELECT set_config('genmigration.statement_timeout', current_setting('statement_timeout'), false);
SET statement_timeout = '1h';
SELECT set_config('genmigration.lock_timeout', current_setting('lock_timeout'), false);
SET lock_timeout = 0;
DROP INDEX CONCURRENTLY IF EXISTS "public"."idx_env_builds_env_max_ram_mb";
SELECT set_config('statement_timeout', current_setting('genmigration.statement_timeout'), false);
SELECT set_config('lock_timeout', current_setting('genmigration.lock_timeout'), false);
