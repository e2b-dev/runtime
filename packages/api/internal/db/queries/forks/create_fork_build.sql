-- name: CreateForkBuild :one
-- The caller supplies both IDs so a retry after a lost commit reply
-- can recover the same fork without appending a second assignment.
-- With refuse_deleted, a fork whose project is deleted, or whose sandbox's
-- record is deleted, inserts nothing and returns no row. With or without it,
-- so does a repeat that started before an earlier attempt committed: it
-- inserts nothing and cannot see that attempt's rows. So no row is a refusal
-- only when a second run returns none either.
WITH live_project AS (
    -- FOR KEY SHARE is the lock the foreign key of the record takes when it
    -- is inserted. A project deletion holds the row FOR UPDATE, so this read
    -- waits for it and then tests the deleted_at it committed.
    SELECT t.id
    FROM public.teams t
    WHERE t.id = @team_id
      AND t.deleted_at IS NULL
    FOR KEY SHARE
), fork_env AS (
    INSERT INTO public.envs (id, team_id, cluster_id, public, source, updated_at)
    SELECT @fork_env_id, @team_id, @cluster_id, FALSE, 'fork', now()
    WHERE CASE
        WHEN @refuse_deleted::boolean THEN
            EXISTS (SELECT 1 FROM live_project)
            -- A sandbox that never saved has no row and passes. The record's
            -- own delete time is tested too: a row the backfill has not
            -- reached does not carry it.
            AND NOT EXISTS (
                SELECT 1
                FROM public.snapshots s
                JOIN public.envs e ON e.id = s.env_id
                WHERE s.sandbox_id = @sandbox_id
                  AND (s.env_deleted_at IS NOT NULL OR e.deleted_at IS NOT NULL)
            )
        ELSE TRUE
    END
    ON CONFLICT (id) DO NOTHING
    RETURNING id, team_id
), fork_build AS (
    INSERT INTO public.env_builds (
        id, env_id, team_id, status_group, updated_at, cluster_node_id,
        vcpu, ram_mb, free_disk_size_mb, total_disk_size_mb,
        kernel_version, firecracker_version, envd_version,
        cpu_architecture, cpu_family, cpu_model, cpu_model_name, cpu_flags,
        max_vcpu, max_ram_mb, start_memory_mb, disk_resizes_mb, parent_build_id
    )
    SELECT
        @build_id, e.id, e.team_id, 'in_progress', now(), @origin_node_id,
        @vcpu, @ram_mb, @free_disk_size_mb, @total_disk_size_mb,
        @kernel_version, @firecracker_version, @envd_version,
        b.cpu_architecture, b.cpu_family, b.cpu_model, b.cpu_model_name, b.cpu_flags,
        COALESCE(b.max_vcpu, NULLIF(@max_vcpu::bigint, 0)),
        COALESCE(b.max_ram_mb, NULLIF(@max_ram_mb::bigint, 0)),
        @start_memory_mb,
        sqlc.narg(disk_resizes_mb)::bigint[],
        -- The checkpoint reads the files this run of the sandbox was started
        -- from. That build is recorded when it is another sandbox's save or
        -- another fork's checkpoint: a sandbox that never saved has no other
        -- row that says so. The sandbox's own saves, earlier and later, are
        -- tied to the checkpoint by forks.sandbox_id. envs, not the view of
        -- live records, so that a deleted sandbox's record is still found.
        CASE
            WHEN source_env.source = 'fork' THEN b.id
            WHEN source_env.source = 'snapshot'
             AND b.env_id IS DISTINCT FROM (
                 SELECT s.env_id FROM public.snapshots s WHERE s.sandbox_id = @sandbox_id
             )
            THEN b.id
        END
    FROM fork_env e
    LEFT JOIN public.env_builds b ON b.id = @source_build_id
    LEFT JOIN public.envs source_env ON source_env.id = b.env_id
    RETURNING id, env_id, max_ram_mb
), fork AS (
    INSERT INTO public.forks (env_id, build_id, sandbox_id, origin_node_id)
    SELECT env_id, id, @sandbox_id, @origin_node_id FROM fork_build
    RETURNING env_id, build_id
), assignment AS (
    INSERT INTO public.env_build_assignments (env_id, build_id, tag)
    SELECT env_id, build_id, 'default' FROM fork
)
SELECT id AS build_id, max_ram_mb FROM fork_build
UNION ALL
SELECT b.id AS build_id, b.max_ram_mb
FROM public.forks f
JOIN public.env_builds b ON b.id = f.build_id AND b.env_id = f.env_id
WHERE f.env_id = @fork_env_id AND f.build_id = @build_id
  AND f.sandbox_id = @sandbox_id AND b.team_id = @team_id
  AND b.status_group = 'in_progress';

-- name: FinishForkBuild :exec
-- Retrying publication must never turn a failed checkpoint into a ready build.
UPDATE public.env_builds
SET status_group = 'ready', updated_at = now(), finished_at = now(),
    total_disk_size_mb = COALESCE(sqlc.narg(total_disk_size_mb)::bigint, total_disk_size_mb),
    free_disk_size_mb = COALESCE(sqlc.narg(free_disk_size_mb)::bigint, free_disk_size_mb),
    -- As in FinishSnapshotBuild: what is still open is only known again with the size.
    disk_resizes_mb = CASE WHEN sqlc.narg(total_disk_size_mb)::bigint IS NULL THEN disk_resizes_mb ELSE sqlc.narg(disk_resizes_mb)::bigint[] END
WHERE id = @build_id AND env_id = @fork_env_id::text AND status_group = 'in_progress';
