-- name: LookupActiveAPIKey :one
SELECT k.api_key_hash FROM public.team_api_keys k
JOIN public.teams t ON t.id = k.team_id
WHERE k.id = @key_id AND k.team_id = @project_id AND t.deleted_at IS NULL;
