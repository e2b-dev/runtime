-- name: ListOwnClusterTeamIDs :many
-- One page of the live teams on the API's own cluster, which store no cluster,
-- by ID.
SELECT t.id
FROM public.teams t
WHERE t.cluster_id IS NULL
  AND t.deleted_at IS NULL
  AND t.id > @after_id::uuid
ORDER BY t.id
LIMIT @batch_size;
