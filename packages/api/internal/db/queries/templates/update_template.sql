-- name: UpdateTemplate :one
UPDATE "public"."envs" e
SET public = @public
WHERE e.id = @template_id
  AND e.team_id = @team_id
  AND e.source = 'template'
  AND e.deleted_at IS NULL
RETURNING e.id;
