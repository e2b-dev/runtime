-- +goose Up
-- +goose StatementBegin
ALTER TABLE sandbox_logs_local
    ADD COLUMN IF NOT EXISTS workload_type LowCardinality(String) DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_id String DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_revision String DEFAULT '' CODEC (ZSTD(1));
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_logs_local
    ADD INDEX IF NOT EXISTS idx_workload_id workload_id TYPE bloom_filter GRANULARITY 4;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_logs
    ADD COLUMN IF NOT EXISTS workload_type LowCardinality(String) DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_id String DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_revision String DEFAULT '' CODEC (ZSTD(1));
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_egress_local
    ADD COLUMN IF NOT EXISTS workload_type LowCardinality(String) DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_id String DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_revision String DEFAULT '' CODEC (ZSTD(1));
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_egress_local
    ADD INDEX IF NOT EXISTS idx_workload_id workload_id TYPE bloom_filter GRANULARITY 4;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_egress
    ADD COLUMN IF NOT EXISTS workload_type LowCardinality(String) DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_id String DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_revision String DEFAULT '' CODEC (ZSTD(1));
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_events_local
    ADD COLUMN IF NOT EXISTS workload_type LowCardinality(String) DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_id String DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_revision String DEFAULT '' CODEC (ZSTD(1));
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_events_local
    ADD INDEX IF NOT EXISTS idx_workload_id workload_id TYPE bloom_filter GRANULARITY 4;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_events
    ADD COLUMN IF NOT EXISTS workload_type LowCardinality(String) DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_id String DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_revision String DEFAULT '' CODEC (ZSTD(1));
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_host_stats_local
    ADD COLUMN IF NOT EXISTS workload_type LowCardinality(String) DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_id String DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_revision String DEFAULT '' CODEC (ZSTD(1));
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_host_stats_local
    ADD INDEX IF NOT EXISTS idx_workload_id workload_id TYPE bloom_filter GRANULARITY 4;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_host_stats
    ADD COLUMN IF NOT EXISTS workload_type LowCardinality(String) DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_id String DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_revision String DEFAULT '' CODEC (ZSTD(1));
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_metrics_gauge_local
    ADD COLUMN IF NOT EXISTS workload_type LowCardinality(String) DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_id String DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_revision String DEFAULT '' CODEC (ZSTD(1));
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_metrics_gauge_local
    ADD INDEX IF NOT EXISTS idx_workload_id workload_id TYPE bloom_filter GRANULARITY 4;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_metrics_gauge
    ADD COLUMN IF NOT EXISTS workload_type LowCardinality(String) DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_id String DEFAULT '' CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS workload_revision String DEFAULT '' CODEC (ZSTD(1));
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_metrics_gauge_mv MODIFY QUERY
SELECT
    toDateTime64(TimeUnix, 9) AS timestamp,
    Attributes['sandbox_id'] AS sandbox_id,
    Attributes['team_id'] AS team_id,
    Attributes['build_id'] AS build_id,
    Attributes['sandbox_type'] AS sandbox_type,
    Attributes['workload_type'] AS workload_type,
    Attributes['workload_id'] AS workload_id,
    Attributes['workload_revision'] AS workload_revision,
    MetricName AS metric_name,
    Value AS value
FROM metrics_gauge
WHERE MetricName LIKE 'e2b.sandbox.%';
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
ALTER TABLE sandbox_metrics_gauge_mv MODIFY QUERY
SELECT
    toDateTime64(TimeUnix, 9) AS timestamp,
    Attributes['sandbox_id'] AS sandbox_id,
    Attributes['team_id'] AS team_id,
    Attributes['build_id'] AS build_id,
    Attributes['sandbox_type'] AS sandbox_type,
    MetricName AS metric_name,
    Value AS value
FROM metrics_gauge
WHERE MetricName LIKE 'e2b.sandbox.%';
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_metrics_gauge
    DROP COLUMN IF EXISTS workload_revision,
    DROP COLUMN IF EXISTS workload_id,
    DROP COLUMN IF EXISTS workload_type;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_metrics_gauge_local DROP INDEX IF EXISTS idx_workload_id;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_metrics_gauge_local
    DROP COLUMN IF EXISTS workload_revision,
    DROP COLUMN IF EXISTS workload_id,
    DROP COLUMN IF EXISTS workload_type;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_host_stats
    DROP COLUMN IF EXISTS workload_revision,
    DROP COLUMN IF EXISTS workload_id,
    DROP COLUMN IF EXISTS workload_type;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_host_stats_local DROP INDEX IF EXISTS idx_workload_id;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_host_stats_local
    DROP COLUMN IF EXISTS workload_revision,
    DROP COLUMN IF EXISTS workload_id,
    DROP COLUMN IF EXISTS workload_type;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_events
    DROP COLUMN IF EXISTS workload_revision,
    DROP COLUMN IF EXISTS workload_id,
    DROP COLUMN IF EXISTS workload_type;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_events_local DROP INDEX IF EXISTS idx_workload_id;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_events_local
    DROP COLUMN IF EXISTS workload_revision,
    DROP COLUMN IF EXISTS workload_id,
    DROP COLUMN IF EXISTS workload_type;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_egress
    DROP COLUMN IF EXISTS workload_revision,
    DROP COLUMN IF EXISTS workload_id,
    DROP COLUMN IF EXISTS workload_type;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_egress_local DROP INDEX IF EXISTS idx_workload_id;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_egress_local
    DROP COLUMN IF EXISTS workload_revision,
    DROP COLUMN IF EXISTS workload_id,
    DROP COLUMN IF EXISTS workload_type;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_logs
    DROP COLUMN IF EXISTS workload_revision,
    DROP COLUMN IF EXISTS workload_id,
    DROP COLUMN IF EXISTS workload_type;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_logs_local DROP INDEX IF EXISTS idx_workload_id;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_logs_local
    DROP COLUMN IF EXISTS workload_revision,
    DROP COLUMN IF EXISTS workload_id,
    DROP COLUMN IF EXISTS workload_type;
-- +goose StatementEnd
