-- +goose Up
-- +goose StatementBegin
SET LOCAL lock_timeout = '5s';

-- The fixed shards that cmd/seed-local and cmd/seed-default-templates give
-- their teams.
UPDATE public.teams
SET shard = CASE id WHEN '0b8a3ded-4489-4722-afd1-1d82e64ec2d5' THEN 1 ELSE 2 END
WHERE id IN ('0b8a3ded-4489-4722-afd1-1d82e64ec2d5', 'e2b00000-0000-4000-8000-000000000001')
  AND shard IS NULL
  AND deleted_at IS NULL;

-- The next migrations require a shard for each live team. A caller of the
-- management API can hold the shard of a team, so never draw one here. Stop
-- before the constraint exists, because an unvalidated CHECK already refuses
-- every update of a row that breaks it.
DO $$
DECLARE
    missing bigint;
BEGIN
    SELECT count(*) INTO missing
    FROM public.teams
    WHERE shard IS NULL AND deleted_at IS NULL;

    IF missing > 0 THEN
        RAISE EXCEPTION '% live teams have no shard. Set teams.shard of each to the shard that the caller of the management API holds for it, then migrate again. If no caller holds one, set any value from 0 to 1073741823 that no other team has.', missing;
    END IF;
END
$$;
-- +goose StatementEnd

-- +goose Down
-- Down migrations are not supported.
