-- Project provisioning for the control-plane management interface. These
-- statements mirror the project upsert queries on the project database pool so
-- project creation/reconciliation and limits projection commit in one
-- transaction.

-- name: LockManagedProjectForProvision :one
SELECT slug, cluster_id, shard, deleted_at FROM public.teams
WHERE id = sqlc.arg(id)::uuid
FOR UPDATE;

-- DO NOTHING covers the case where the lock above found nothing and another
-- request inserted the same id before this ran: no row means that happened. A
-- slug collision is a different constraint and still raises.
-- name: InsertManagedProject :one
INSERT INTO public.teams (id, name, slug, email, is_blocked, cluster_id, shard)
VALUES (
    sqlc.arg(id)::uuid,
    sqlc.arg(name)::text,
    sqlc.arg(slug)::text,
    sqlc.arg(email)::text,
    false,
    sqlc.narg(cluster_id)::uuid,
    sqlc.arg(shard)::integer
)
ON CONFLICT (id) DO NOTHING
RETURNING id, name, slug, email, cluster_id, shard::integer AS shard;

-- Touches only the properties the caller synchronizes. is_blocked stays because
-- an operator's decision must outlive a routine push. A shard is only ever
-- set, never replaced.
-- name: UpdateManagedProject :one
UPDATE public.teams
SET
    name = sqlc.arg(name)::text,
    slug = sqlc.arg(slug)::text,
    email = sqlc.arg(email)::text,
    shard = COALESCE(shard, sqlc.arg(shard)::integer)
WHERE id = sqlc.arg(id)::uuid
RETURNING id, name, slug, email, cluster_id, shard::integer AS shard;

-- Follows a slug change: every alias the project holds under an earlier
-- namespace is also given under the new one, so templates stay reachable by the
-- new slug while the old names keep working.
-- name: CopyProjectAliasesToNamespace :many
WITH live_templates AS MATERIALIZED (
    SELECT id
    FROM public.envs
    WHERE team_id = sqlc.arg(project_id)::uuid AND deleted_at IS NULL
    FOR SHARE
),
candidates AS (
    SELECT DISTINCT ON (ea.alias) ea.alias, ea.env_id, ea.is_renamable
    FROM public.env_aliases ea
    JOIN live_templates t ON t.id = ea.env_id
    WHERE ea.namespace IS NOT NULL
      AND ea.namespace <> sqlc.arg(namespace)::text
    ORDER BY ea.alias, ea.namespace = sqlc.arg(previous_namespace)::text DESC, ea.namespace
),
copied AS (
    INSERT INTO public.env_aliases (alias, env_id, is_renamable, namespace)
    SELECT alias, env_id, is_renamable, sqlc.arg(namespace)::text
    FROM candidates
    ON CONFLICT (alias, namespace) DO NOTHING
)
SELECT c.alias
FROM candidates c
JOIN public.env_aliases existing
    ON existing.alias = c.alias
   AND existing.namespace = sqlc.arg(namespace)::text
   AND existing.env_id <> c.env_id;

-- name: IsLiveProject :one
SELECT EXISTS (
    SELECT 1 FROM public.teams
    WHERE id = sqlc.arg(project_id)::uuid AND deleted_at IS NULL
) AS live;
