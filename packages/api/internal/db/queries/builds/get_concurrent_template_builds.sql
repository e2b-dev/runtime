-- name: GetConcurrentTemplateBuilds :many
SELECT DISTINCT eb.* FROM env_build_assignments eba
JOIN env_builds eb ON eb.id = eba.build_id
WHERE
    eba.env_id = @template_id
    -- A snapshot that is being saved under a template's name is assigned to
    -- the template while its files are written. Its build stays the sandbox's
    -- and is not the template's to cancel. A build that names no record is
    -- still returned.
    AND (eb.env_id IS NULL OR eb.env_id = eba.env_id)
    AND eb.status_group IN ('pending', 'in_progress')
    AND eb.id != @current_build_id
    AND eba.tag IN (
        SELECT tag FROM env_build_assignments
        WHERE build_id = @current_build_id AND env_id = @template_id
    );