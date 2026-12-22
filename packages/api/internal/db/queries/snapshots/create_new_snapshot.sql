-- name: UpsertSnapshot :one
WITH new_template AS (
    INSERT INTO "public"."envs" (id, public, created_by, team_id, updated_at, source, cluster_id)
    SELECT @template_id, FALSE, NULL, @team_id, now(), 'snapshot', @cluster_id
    WHERE NOT EXISTS (
        SELECT id
        FROM "public"."snapshots" s
        WHERE s.sandbox_id = @sandbox_id
    ) RETURNING id
),

-- Create a new snapshot or update an existing one
snapshot as (
    INSERT INTO "public"."snapshots" (
       sandbox_id,
       base_env_id,
       team_id,
       env_id,
       metadata,
       sandbox_started_at,
       env_secure,
       allow_internet_access,
       origin_node_id,
       auto_pause,
       config,
       created_at
    )
    VALUES (
            @sandbox_id,
            @base_template_id,
            @team_id,
            -- If snapshot already exists, new_template id will be null, env_id can't be null, so use placeholder ''
            COALESCE((SELECT id FROM new_template), ''),
            @metadata,
            @started_at,
            @secure,
            @allow_internet_access,
            @origin_node_id,
            @auto_pause,
            @config,
            now()
   )
    ON CONFLICT (sandbox_id) DO UPDATE SET
        -- Keep the last ready build's settings until FinishSnapshotBuild
        -- publishes the new capture. The first insert has no ready build yet.
        -- An inserted row points at the env created above, which is live, so
        -- env_deleted_at stays NULL. An existing row keeps its env, and a soft
        -- delete of that env stamped it; this only fills a row the backfill
        -- has not reached. COALESCE keeps a stamp committed after this
        -- statement's snapshot was taken, which the subquery cannot see.
        env_deleted_at = COALESCE(
            snapshots.env_deleted_at,
            (SELECT e.deleted_at FROM "public"."envs" e WHERE e.id = snapshots.env_id)
        )
    RETURNING env_id as template_id
),

-- Look up source build once so CPU compatibility and limits stay pinned to the
-- original build instead of the node the pause ran on. LEFT JOIN keeps the
-- insert working when the source build row is missing.
source_build as (
    SELECT
        eb.id,
        eb.env_id,
        -- Reads envs so that a deleted sandbox's record is still found: a
        -- sandbox started from its build keeps the link.
        (SELECT e.source FROM "public"."envs" e WHERE e.id = eb.env_id) AS env_source,
        eb.cpu_architecture,
        eb.cpu_family,
        eb.cpu_model,
        eb.cpu_model_name,
        eb.cpu_flags,
        eb.max_vcpu,
        eb.max_ram_mb
    FROM "public"."env_builds" eb
    WHERE eb.id = @source_build_id
),

new_build as (
    INSERT INTO "public"."env_builds" (
        env_id,
        team_id,
        vcpu,
        ram_mb,
        free_disk_size_mb,
        kernel_version,
        firecracker_version,
        envd_version,
        status_group,
        cluster_node_id,
        total_disk_size_mb,
        updated_at,
        cpu_architecture,
        cpu_family,
        cpu_model,
        cpu_model_name,
        cpu_flags,
        max_vcpu,
        max_ram_mb,
        start_memory_mb,
        filesystem_only,
        parent_build_id
    )
    SELECT
        snapshot.template_id,
        @team_id,
        @vcpu,
        @ram_mb,
        @free_disk_size_mb,
        @kernel_version,
        @firecracker_version,
        @envd_version,
        @status_group,
        @origin_node_id,
        @total_disk_size_mb,
        now(),
        source_build.cpu_architecture,
        source_build.cpu_family,
        source_build.cpu_model,
        source_build.cpu_model_name,
        source_build.cpu_flags,
        source_build.max_vcpu,
        -- A build an older writer made without the maximum falls back to the
        -- snapshot's newest build that has one, so the next pause heals it.
        COALESCE(
            source_build.max_ram_mb,
            (SELECT eb.max_ram_mb
               FROM "public"."env_builds" eb
              WHERE eb.env_id = snapshot.template_id
                AND eb.max_ram_mb IS NOT NULL
              ORDER BY eb.created_at DESC
              LIMIT 1)
        ),
        sqlc.narg(start_memory_mb),
        @build_filesystem_only,
        -- The source build is the one this run of the sandbox started from,
        -- also after a snapshot has moved the sandbox onto its own new
        -- build. It is recorded only when it is another sandbox's save or a
        -- fork's checkpoint: a template's build and the sandbox's own leave
        -- NULL.
        CASE
            WHEN source_build.env_source IN ('snapshot', 'fork')
             AND source_build.env_id IS DISTINCT FROM snapshot.template_id
            THEN source_build.id
        END
    FROM snapshot
    LEFT JOIN source_build ON TRUE
    RETURNING id as build_id, max_ram_mb
),

-- Create the build assignment edge (explicit, not relying on trigger)
build_assignment as (
    INSERT INTO "public"."env_build_assignments" (env_id, build_id, tag)
    VALUES (
        (SELECT template_id FROM snapshot),
        (SELECT build_id FROM new_build),
        'default'
    )
    RETURNING build_id, env_id as template_id
)

-- max_ram_mb tells the caller whether the build has a memory maximum, so a
-- pause that records no start_memory_mb for one can be reported.
SELECT build_assignment.build_id, build_assignment.template_id, new_build.max_ram_mb
FROM build_assignment, new_build;
