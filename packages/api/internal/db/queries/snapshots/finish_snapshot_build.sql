-- name: FinishSnapshotBuild :exec
-- Publish the captured settings with the ready build in one statement.
-- A newer ready assignment (for example, an admin restore during capture)
-- keeps its settings even if this build finishes later.
WITH ready AS (
    UPDATE public.env_builds eb
    SET status_group = 'ready',
        finished_at = now(),
        reason = @reason,
        version = NULL,
        filesystem_only = @filesystem_only,
        total_disk_size_mb = COALESCE(sqlc.narg(total_disk_size_mb)::bigint, eb.total_disk_size_mb),
        free_disk_size_mb = COALESCE(sqlc.narg(free_disk_size_mb)::bigint, eb.free_disk_size_mb),
        -- What is still open is only known again with the size.
        disk_resizes_mb = CASE WHEN sqlc.narg(total_disk_size_mb)::bigint IS NULL THEN eb.disk_resizes_mb ELSE sqlc.narg(disk_resizes_mb)::bigint[] END,
        envd_unresponsive = NULLIF(@envd_unresponsive::boolean, FALSE)
    WHERE eb.id = @build_id
    RETURNING eb.id, eb.env_id
)
UPDATE public.snapshots s
SET metadata = @metadata,
    sandbox_started_at = @started_at,
    allow_internet_access = COALESCE(sqlc.narg(allow_internet_access)::boolean, s.allow_internet_access),
    origin_node_id = @origin_node_id,
    auto_pause = @auto_pause,
    config = @config
FROM ready
WHERE s.sandbox_id = @sandbox_id
  AND s.env_id = ready.env_id
  AND ready.id = (
      -- The SELECT sees the pre-update status, so include this build explicitly.
      SELECT a.build_id
      FROM public.env_build_assignments a
      JOIN public.env_builds b ON b.id = a.build_id
      WHERE a.env_id = s.env_id AND a.tag = 'default'
        AND (a.build_id = ready.id OR b.status_group = 'ready')
      ORDER BY a.created_at DESC, a.build_id DESC
      LIMIT 1
  );

-- name: GetSnapshotBuildStatusAfterCommit :one
-- A lost connection can leave COMMIT in flight. Wait for its write lock
-- before deciding whether it is safe to retry publication.
SELECT eb.status_group
FROM public.env_builds eb
WHERE eb.id = @build_id
FOR SHARE;
