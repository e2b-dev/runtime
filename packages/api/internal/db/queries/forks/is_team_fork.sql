-- name: IsTeamFork :one
SELECT EXISTS (
    SELECT 1
    FROM public.active_envs AS e
    WHERE e.id = @env_id
      AND e.team_id = @team_id
      AND e.source = 'fork'
) AS is_fork;
