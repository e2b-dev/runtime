-- name: ListSandboxRecordsPage :many
-- One page of a team's sandbox records created since created_from, newest
-- first, deleted or not: no index holds the delete time, so the caller keeps
-- the deleted ones. Source 'snapshot' only: a fork's record is not a sandbox's.
-- It runs on the read replica, which lacks a migration's column until it has
-- replayed the migration, so it must not read a column in the release that
-- adds it.
SELECT e.id, e.created_at, e.deleted_at, e.cluster_id
FROM public.envs e
WHERE e.team_id = @team_id
  AND e.source = 'snapshot'
  AND e.created_at >= @created_from::timestamptz
  AND (e.created_at, e.id) < (@after_created_at::timestamptz, @after_id::text)
ORDER BY e.created_at DESC, e.id DESC
LIMIT @batch_size;
