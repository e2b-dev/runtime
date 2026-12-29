-- name: ListTemplateTagGroupsByNameDesc :many
WITH tag_window AS (
    SELECT
        eba.tag,
        MAX(eba.created_at)::timestamptz AS latest_assigned_at
    FROM public.env_build_assignments eba
    JOIN public.env_builds eb ON eb.id = eba.build_id
    WHERE eba.env_id = sqlc.arg(template_id)::text
      AND eb.status_group = 'ready'
      -- tags and search input are lowercased on write, so matching is case-insensitive
      AND (
          sqlc.arg(search)::text = ''
          OR strpos(eba.tag, sqlc.arg(search)::text) > 0
      )
      AND (
          sqlc.narg(cursor_tag)::text IS NULL
          OR eba.tag < sqlc.narg(cursor_tag)::text
      )
    GROUP BY eba.tag
    ORDER BY tag DESC
    LIMIT sqlc.arg(tags_limit_plus_one)::int
)
SELECT
    a.assignment_id,
    tw.tag,
    a.build_id,
    a.assigned_at,
    a.build_created_at,
    a.build_finished_at,
    tw.latest_assigned_at
FROM tag_window tw
CROSS JOIN LATERAL (
    SELECT
        eba.id AS assignment_id,
        eba.build_id,
        eba.created_at AS assigned_at,
        eb.created_at AS build_created_at,
        eb.finished_at AS build_finished_at
    FROM public.env_build_assignments eba
    JOIN public.env_builds eb ON eb.id = eba.build_id
    WHERE eba.env_id = sqlc.arg(template_id)::text
      AND eba.tag = tw.tag
      -- Skip newer non-ready builds before the join, but keep undated assignments.
      AND (eba.created_at <= tw.latest_assigned_at) IS NOT FALSE
      AND eb.status_group = 'ready'
    ORDER BY eba.created_at DESC, eba.id DESC
    LIMIT sqlc.arg(assignment_limit_plus_one)::int
) a
ORDER BY tw.tag DESC, a.assigned_at DESC, a.assignment_id DESC;
