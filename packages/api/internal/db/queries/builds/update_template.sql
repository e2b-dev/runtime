-- name: ClaimPendingTemplateBuild :execrows
UPDATE "public"."env_builds"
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
    updated_at = NOW()
WHERE
    id = @build_uuid
    AND status_group = 'pending';