-- name: CheckAliasConflictsWithTemplateID :one
SELECT EXISTS(
    -- envs, not active_envs: an id stays reserved while its env row exists
    -- (even soft-deleted), so an alias must not shadow it.
    SELECT 1
    FROM "public"."envs"
    WHERE id = @alias
);

-- name: CheckAliasExistsInNamespace :one
-- Check if alias exists within a specific namespace.
-- Used for namespace-aware lookups. Returns the ID of the template it names.
-- When the statement is planned with its parameter values, the two namespace
-- comparisons let the planner use both columns of the unique index on (alias,
-- namespace), for a NULL namespace too.
SELECT env_id
FROM "public"."env_aliases"
WHERE alias = @alias
  AND (namespace = sqlc.narg(namespace) OR (namespace IS NULL AND sqlc.narg(namespace) IS NULL));
