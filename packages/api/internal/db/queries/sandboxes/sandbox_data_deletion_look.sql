-- name: LookAtDeletedSandboxRecords :many
-- A record comes back whatever its team, its source and its delete time: the
-- caller tests them. With the team as a condition the planner can walk every
-- record of the team.
-- sandbox_id is NULL unless exactly one row of snapshots names the record,
-- which no constraint ensures. forked and snapshotted are read through every
-- row that names it, so where two sandboxes do, the mark of either counts.
-- Where none does, there is no sandbox to ask about and both are false. That
-- is not "no mark": a caller tests sandbox_id first.
SELECT e.id AS record_id, e.team_id, e.source, e.cluster_id, e.created_at, e.deleted_at,
       t.cluster_id AS team_cluster_id, t.deleted_at AS team_deleted_at,
       s.sandbox_id,
       EXISTS (SELECT 1 FROM public.snapshots n JOIN public.forks f ON f.sandbox_id = n.sandbox_id
               WHERE n.env_id = e.id) AS forked,
       EXISTS (SELECT 1 FROM public.snapshots n JOIN public.snapshot_templates st ON st.sandbox_id = n.sandbox_id
               WHERE n.env_id = e.id) AS snapshotted,
       b.saves, b.newest_save_at,
       -- A save tags its own record in the statement that writes its build,
       -- whatever team that build carries. A count that differs from saves can
       -- be a build under the record that the reads by team do not see.
       (SELECT count(DISTINCT a.build_id) FROM public.env_build_assignments a
        WHERE a.env_id = e.id) AS tagged_builds
FROM public.envs e
JOIN public.teams t ON t.id = e.team_id
LEFT JOIN public.snapshots s
    ON s.env_id = e.id
   AND (SELECT count(*) FROM public.snapshots n WHERE n.env_id = e.id) = 1
CROSS JOIN LATERAL (
    -- The cast spells out timestamp with time zone: the Go type that sqlc
    -- gives timestamptz here cannot hold the NULL of a record without a build.
    SELECT count(*) AS saves, max(eb.created_at)::timestamp with time zone AS newest_save_at
    FROM public.env_builds eb
    -- By team and record: the only index that holds every build of a record
    -- starts with the team.
    WHERE eb.team_id = e.team_id AND eb.env_id = e.id
) b
WHERE e.id = ANY (@record_ids::text[]);

-- name: ListMadeFromSandboxRecords :many
-- A record that has no build under the team has no row. A record's builds
-- are found by the team, as the look's saves are: a caller asks only about a
-- record whose look counts as many tagged builds as saves.
SELECT eb.env_id::text AS record_id,
       -- Every save tags its own record 'default': that is not a name.
       bool_or(EXISTS (SELECT 1 FROM public.env_build_assignments a
                       WHERE a.build_id = eb.id AND a.env_id <> eb.env_id)) AS named,
       -- OFFSET 0: without it the planner can hash the link of every build in the table.
       bool_or(EXISTS (SELECT 1 FROM public.env_builds c WHERE c.parent_build_id = eb.id OFFSET 0)) AS has_child
FROM public.env_builds eb
WHERE eb.team_id = @team_id::uuid
  AND eb.env_id = ANY (@record_ids::text[])
GROUP BY eb.env_id;
