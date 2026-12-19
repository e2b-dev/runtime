#!/usr/bin/env bats

# ClickHouse caps itself at 80% of the memory it sees. In a container without
# a limit that is the whole host, the share HUGEPAGES reserves included, so on
# the recommended 12 GiB host its cap is above what is left and the kernel's
# OOM killer is what stops it. With a limit it refuses the query instead.
#
# Like container-logs.bats, this file needs the compose plugin (to render
# compose.yaml; no daemon is involved) and `jq` on PATH.

setup() {
  cd "$BATS_TEST_DIRNAME/.." || return 1
}

# mem_limit SERVICE [NAME=value ...]: the service's memory limit in bytes as
# compose renders it, or "none". CLICKHOUSE_MEM_LIMIT is unset unless an
# assignment gives it, so the runner's own shell does not change the result.
mem_limit() {
  local service="$1"
  shift
  env -u CLICKHOUSE_MEM_LIMIT "$@" \
    docker compose --project-directory compose config --format json |
    jq -r --arg service "$service" '.services[$service].mem_limit // "none"'
}

@test "unset, clickhouse is limited to 2 GiB" {
  got="$(mem_limit clickhouse)"
  [ "$got" = 2147483648 ] || { echo "compose renders: $got"; return 1; }
}

@test "CLICKHOUSE_MEM_LIMIT raises the limit for a larger host" {
  got="$(mem_limit clickhouse CLICKHOUSE_MEM_LIMIT=40g)"
  [ "$got" = 42949672960 ] || { echo "compose renders: $got"; return 1; }
}

@test "CLICKHOUSE_MEM_LIMIT=0 removes the limit" {
  got="$(mem_limit clickhouse CLICKHOUSE_MEM_LIMIT=0)"
  [ "$got" = none ] || { echo "compose renders: $got"; return 1; }
}

# The sandboxes run in the orchestrator's care: an OOM kill there ends all of
# them, so it must not carry a limit of its own.
@test "the orchestrator has no memory limit" {
  got="$(mem_limit orchestrator)"
  [ "$got" = none ] || { echo "compose renders: $got"; return 1; }
}
