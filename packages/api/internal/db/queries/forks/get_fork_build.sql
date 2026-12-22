-- name: GetForkBuild :one
-- Private boot path. A caller cannot substitute a template build, a pause,
-- a checkpoint of another sandbox, or a build that has not been published.
SELECT b.*
FROM public.forks f
JOIN public.env_builds b ON b.id = f.build_id AND b.env_id = f.env_id
JOIN public.active_envs e ON e.id = f.env_id AND e.team_id = b.team_id
WHERE f.env_id = @fork_env_id
  AND e.source = 'fork'
  AND e.cluster_id IS NOT DISTINCT FROM sqlc.narg(cluster_id)::uuid
  AND f.build_id = @build_id
  AND f.sandbox_id = @sandbox_id
  AND b.team_id = @team_id::uuid
  AND b.status_group = 'ready';
