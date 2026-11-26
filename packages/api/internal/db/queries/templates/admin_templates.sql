-- name: AdminListTemplateAliases :many
-- The aliases of the given templates: aliases without a namespace first, then
-- by namespace and alias.
SELECT id, env_id, alias, namespace, is_renamable
FROM public.env_aliases
WHERE env_id = ANY(sqlc.arg(template_ids)::text[])
ORDER BY env_id, namespace NULLS FIRST, alias;

-- name: AdminCreateNakedTemplateAlias :one
-- Adds an alias without a namespace, which resolves for every team. Returns
-- no row when the alias is already taken.
INSERT INTO public.env_aliases (alias, env_id, is_renamable, namespace)
VALUES (@alias, @template_id, TRUE, NULL)
ON CONFLICT (alias, namespace) DO NOTHING
RETURNING id, env_id, alias, namespace, is_renamable;

-- name: AdminDeleteNakedTemplateAlias :one
-- Removes an alias without a namespace; a namespaced alias is not touched.
DELETE FROM public.env_aliases
WHERE id = @alias_id AND namespace IS NULL
RETURNING id, env_id, alias;

-- name: AdminCreateDefaultTemplate :one
-- Returns no row when the template is already a default template.
INSERT INTO public.env_defaults (env_id, description)
VALUES (@template_id, sqlc.narg(description))
ON CONFLICT (env_id) DO NOTHING
RETURNING env_id, description;

-- name: AdminUpdateDefaultTemplateDescription :one
UPDATE public.env_defaults
SET description = sqlc.narg(description)
WHERE env_id = @template_id
RETURNING env_id, description;

-- name: AdminDeleteDefaultTemplate :one
DELETE FROM public.env_defaults
WHERE env_id = @template_id
RETURNING env_id;

-- name: AdminGetTemplateOwner :one
-- The template's owning team and, for a snapshot template, the sandbox it
-- was taken from.
SELECT
    e.id AS template_id,
    t.id AS team_id,
    t.name AS team_name,
    t.email AS team_email,
    st.sandbox_id AS snapshot_sandbox_id
FROM public.active_envs AS e
JOIN public.teams AS t ON t.id = e.team_id
LEFT JOIN public.snapshot_templates AS st ON st.env_id = e.id
WHERE e.id = @template_id;

-- name: AdminGetTemplateIDByBuildID :one
-- The template a build belongs to, by the build's newest assignment.
SELECT eba.env_id
FROM public.env_build_assignments AS eba
JOIN public.active_envs AS e ON e.id = eba.env_id
WHERE eba.build_id = @build_id
ORDER BY eba.created_at DESC
LIMIT 1;
