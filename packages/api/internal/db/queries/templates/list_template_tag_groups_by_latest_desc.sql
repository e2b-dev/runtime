-- name: ListTemplateTagGroupsByLatestDesc :many
WITH scored AS (
    SELECT
        eba.id                                   AS assignment_id,
        eba.tag,
        eba.build_id,
        eba.created_at                           AS assigned_at,
        eb.created_at                            AS build_created_at,
        eb.finished_at                           AS build_finished_at,
        MAX(eba.created_at) OVER (
            PARTITION BY eba.tag
        )::timestamptz                           AS latest_assigned_at,
        ROW_NUMBER() OVER (
            PARTITION BY eba.tag
            ORDER BY eba.created_at DESC, eba.id DESC
        ) AS assignment_rank
    FROM public.env_build_assignments eba
    JOIN public.env_builds eb ON eb.id = eba.build_id
    WHERE eba.env_id = sqlc.arg(template_id)::text
      AND eb.status_group = 'ready'
      -- tags and search input are lowercased on write, so matching is case-insensitive
      AND (
          sqlc.arg(search)::text = ''
          OR strpos(eba.tag, sqlc.arg(search)::text) > 0
      )
),
paged AS (
    SELECT
        assignment_id,
        tag,
        build_id,
        assigned_at,
        build_created_at,
        build_finished_at,
        latest_assigned_at,
        assignment_rank,
        -- Numbers the tags in page order. The assignment limit keeps at least one row per tag.
        DENSE_RANK() OVER (ORDER BY latest_assigned_at DESC, tag ASC) AS tag_rank
    FROM scored
    WHERE assignment_rank <= sqlc.arg(assignment_limit_plus_one)::int
      AND (
          sqlc.narg(cursor_time)::timestamptz IS NULL
          OR latest_assigned_at < sqlc.narg(cursor_time)::timestamptz
          OR (
              latest_assigned_at = sqlc.narg(cursor_time)::timestamptz
              AND tag > sqlc.narg(cursor_tag)::text
          )
      )
)
SELECT
    assignment_id,
    tag,
    build_id,
    assigned_at,
    build_created_at,
    build_finished_at,
    latest_assigned_at
FROM paged
WHERE tag_rank <= sqlc.arg(tags_limit_plus_one)::int
ORDER BY latest_assigned_at DESC, tag ASC, assignment_rank ASC;
