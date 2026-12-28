-- +goose Up
-- +goose StatementBegin
SET LOCAL lock_timeout = '5s';

-- The migrations that added this constraint were removed, because live teams
-- without a shard stopped them. Only a database that already ran them has it.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'public.teams'::regclass AND conname = 'teams_live_shard_check'
    ) THEN
        ALTER TABLE public.teams DROP CONSTRAINT teams_live_shard_check;
    END IF;
END
$$;
-- +goose StatementEnd

-- +goose Down
-- Down migrations are not supported.
