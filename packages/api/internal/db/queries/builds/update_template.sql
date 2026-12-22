-- name: ClaimPendingTemplateBuild :execrows
UPDATE "public"."env_builds" b
SET
    status_group = 'in_progress',
    start_cmd = @start_cmd,
    ready_cmd = @ready_cmd,
    dockerfile = @dockerfile,
    cluster_node_id = @cluster_node_id,
    cpu_architecture = @cpu_architecture,
    cpu_family = @cpu_family,
    cpu_model = @cpu_model,
    cpu_model_name = @cpu_model_name,
    cpu_flags = @cpu_flags,
    -- Recorded only when the build this one is built from is a sandbox's.
    -- envs, not the view of live records, so that a deleted sandbox is still
    -- found.
    parent_build_id = (
        SELECT from_build.id
        FROM "public"."env_builds" from_build
        JOIN "public"."envs" e ON e.id = from_build.env_id
        WHERE from_build.id = sqlc.narg(from_build_id)::uuid
          AND e.source = 'snapshot'
    ),
    updated_at = NOW()
WHERE
    b.id = @build_uuid
    AND b.status_group = 'pending';