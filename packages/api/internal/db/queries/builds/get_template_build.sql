-- name: GetTemplateBuildWithTemplate :one
SELECT sqlc.embed(e), sqlc.embed(eb)
FROM "public"."active_envs" e
JOIN "public"."env_build_assignments" eba ON eba.env_id = e.id
JOIN "public"."env_builds" eb ON eb.id = eba.build_id
WHERE e.id = sqlc.arg(template_id) AND eb.id = sqlc.arg(build_id)
  AND e.source = 'template';

-- Finds a build without knowing its template, so a caller can cache it by build
-- ID alone. A saved sandbox's build is also assigned to its snapshot, which the
-- source filter leaves out. One row per tag matches, hence the LIMIT.
-- name: GetTemplateBuildByID :one
SELECT
    e.id AS template_id,
    e.team_id,
    e.cluster_id,
    eb.status_group,
    eb.reason,
    eb.cluster_node_id
FROM "public"."env_builds" eb
JOIN "public"."env_build_assignments" eba ON eba.build_id = eb.id
JOIN "public"."active_envs" e ON e.id = eba.env_id
WHERE eb.id = sqlc.arg(build_id)
  AND e.source = 'template'
ORDER BY eba.created_at, eba.id
LIMIT 1;
