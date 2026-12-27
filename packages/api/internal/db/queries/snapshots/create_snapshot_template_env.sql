-- name: CreateSnapshotTemplateEnv :one
-- Creates a snapshot_template env entry with source='snapshot_template' and links it to an existing build
-- This is used after UpsertSnapshot to create a persistent snapshot template
--
-- The caller generates snapshot_id outside the pool's retry loop, so a replay
-- reuses it. The conflict guards match only a row this statement could have
-- written; anything else returns no row, which fails the dependent inserts.
--
-- With refuse_deleted, a record in a deleted project is not inserted either:
-- the statement writes nothing and returns no row.
WITH live_project AS (
    -- FOR KEY SHARE is the lock the foreign key of the record takes when it
    -- is inserted. A project deletion holds the row FOR UPDATE, so this read
    -- waits for it and then tests the deleted_at it committed.
    SELECT t.id
    FROM "public"."teams" t
    WHERE t.id = @team_id
      AND t.deleted_at IS NULL
    FOR KEY SHARE
),

admitted AS (
    SELECT 1
    WHERE CASE
        WHEN @refuse_deleted::boolean THEN EXISTS (SELECT 1 FROM live_project)
        ELSE TRUE
    END
),

new_env AS (
    INSERT INTO "public"."envs" (id, public, created_by, team_id, updated_at, source, cluster_id)
    SELECT @snapshot_id, FALSE, NULL, @team_id, now(), 'snapshot_template', @cluster_id
    FROM admitted
    ON CONFLICT (id) DO UPDATE SET updated_at = now()
    WHERE envs.team_id = @team_id
      AND envs.source = 'snapshot_template'
      AND envs.deleted_at IS NULL
    RETURNING id
),

snapshot_template AS (
    INSERT INTO "public"."snapshot_templates" (env_id, sandbox_id, origin_node_id, build_id)
    SELECT
        (SELECT id FROM new_env),
        @sandbox_id,
        @origin_node_id,
        @build_id
    FROM admitted
    ON CONFLICT (env_id) DO NOTHING
    RETURNING env_id
),

build_assignment AS (
    INSERT INTO "public"."env_build_assignments" (env_id, build_id, tag)
    SELECT env_id, @build_id, @tag
    FROM snapshot_template
)

SELECT id AS snapshot_id FROM new_env;
