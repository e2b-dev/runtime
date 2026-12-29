-- name: GetTemplateByAlias :one
-- Resolves a template by alias and namespace
-- @alias: the alias to look up
-- @namespace: the namespace to scope the lookup (NULL for promoted templates)
-- When the statement is planned with its parameter values, the two namespace
-- comparisons let the planner use both columns of the unique index on (alias,
-- namespace), for a NULL namespace too.
SELECT e.id, e.team_id, e.public
FROM public.env_aliases AS ea
JOIN public.active_envs AS e ON e.id = ea.env_id
WHERE ea.alias = @alias
  AND (ea.namespace = sqlc.narg(namespace) OR (ea.namespace IS NULL AND sqlc.narg(namespace) IS NULL))
  AND e.source IN ('template', 'snapshot_template');

-- name: GetTemplateById :one
-- Looks up a template by its ID directly
-- @template_id: the template ID to look up
SELECT e.id, e.team_id, e.public, e.cluster_id
FROM public.active_envs AS e
WHERE e.id = @template_id
  AND e.source IN ('template', 'snapshot_template');
