-- name: GetTeamTemplate :one
SELECT e.id
FROM public.active_envs AS e
WHERE
  e.id = $1
  AND e.team_id = $2
  AND e.source = 'template';
