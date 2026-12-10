-- +goose Up
-- +goose StatementBegin
ALTER TABLE sandbox_host_stats_local
    ADD COLUMN IF NOT EXISTS delta_net_rx_bytes UInt64 DEFAULT 0 CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS delta_net_tx_bytes UInt64 DEFAULT 0 CODEC (ZSTD(1));
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_host_stats
    ADD COLUMN IF NOT EXISTS delta_net_rx_bytes UInt64 DEFAULT 0 CODEC (ZSTD(1)),
    ADD COLUMN IF NOT EXISTS delta_net_tx_bytes UInt64 DEFAULT 0 CODEC (ZSTD(1));
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
ALTER TABLE sandbox_host_stats
    DROP COLUMN IF EXISTS delta_net_rx_bytes,
    DROP COLUMN IF EXISTS delta_net_tx_bytes;
-- +goose StatementEnd

-- +goose StatementBegin
ALTER TABLE sandbox_host_stats_local
    DROP COLUMN IF EXISTS delta_net_rx_bytes,
    DROP COLUMN IF EXISTS delta_net_tx_bytes;
-- +goose StatementEnd
