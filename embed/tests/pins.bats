#!/usr/bin/env bats

# Sandbox and build logs on ClickHouse need an api that reads LOGS_READ_CONFIG
# and accepts a missing LOKI_URL: api v0.11.0 (2026-09-05). The earlier pin
# v0.8.0 has neither and exits at startup, so a compose file that sets the
# override must never ship with it. This test failed on purpose until the pins
# moved; it now keeps them from sliding back below that version.

setup() {
  cd "$BATS_TEST_DIRNAME/.." || return 1
}

@test "api pin is at least v0.11.0, the release that knows LOGS_READ_CONFIG" {
  grep -q 'LOGS_READ_CONFIG: "true"' compose/compose.yaml
  api_tag="$(sed -n 's/^E2B_API_IMAGE=.*:\(v[0-9.]*\).*/\1/p' compose/.env)"
  [ -n "$api_tag" ]
  min=v0.11.0
  lowest="$(printf '%s\n%s\n' "$min" "$api_tag" | sort -V | head -1)"
  if [ "$lowest" != "$min" ]; then
    echo "E2B_API_IMAGE is $api_tag; optional LOKI_URL and LOGS_READ_CONFIG shipped in api $min, and older pins exit on the missing LOKI_URL" >&2
    return 1
  fi
}

# A refused pause keeps the sandbox running only once the api reads
# PAUSE_REFUSAL_RESTORE, and a pause the disk cannot hold is refused up front
# only once the orchestrator reads PAUSE_ADMISSION_DISK_HEADROOM_MIB; both
# shipped in the builds of 2026-10-05, which compose.yaml sets both variables
# for. Older pins ignore the variables and a refusal kills the sandbox, so
# the pins must not slide back below those builds.
@test "api pin is at least the build that reads PAUSE_REFUSAL_RESTORE" {
  grep -q 'PAUSE_REFUSAL_RESTORE: "true"' compose/compose.yaml
  api_tag="$(sed -n 's/^E2B_API_IMAGE=.*:\(v[^ #]*\).*/\1/p' compose/.env)"
  [ -n "$api_tag" ]
  min=v0.14.202610051633
  lowest="$(printf '%s\n%s\n' "$min" "$api_tag" | sort -V | head -1)"
  if [ "$lowest" != "$min" ]; then
    echo "E2B_API_IMAGE is $api_tag; PAUSE_REFUSAL_RESTORE is read from api build $min on" >&2
    return 1
  fi
}

@test "orchestrator pin is at least the build that reads PAUSE_ADMISSION_DISK_HEADROOM_MIB" {
  grep -q 'PAUSE_ADMISSION_DISK_HEADROOM_MIB: "1024"' compose/compose.yaml
  orch_tag="$(sed -n 's/^E2B_ORCHESTRATOR_VERSION=\(v[^ #]*\).*/\1/p' compose/.env)"
  [ -n "$orch_tag" ]
  min=v0.16.202610051633
  lowest="$(printf '%s\n%s\n' "$min" "$orch_tag" | sort -V | head -1)"
  if [ "$lowest" != "$min" ]; then
    echo "E2B_ORCHESTRATOR_VERSION is $orch_tag; PAUSE_ADMISSION_DISK_HEADROOM_MIB is read from orchestrator build $min on" >&2
    return 1
  fi
}

# A create sent while a killed sandbox still holds its pages is refused and
# retried on this host only once the orchestrator reads CREATE_MEMORY_REFUSAL,
# which compose.yaml sets; that shipped in the orchestrator build of
# 2026-10-20. Older pins ignore the variable and the create fails, so the pin
# must not slide back below that build.
@test "orchestrator pin is at least the build that reads CREATE_MEMORY_REFUSAL" {
  grep -q 'CREATE_MEMORY_REFUSAL: "true"' compose/compose.yaml
  orch_tag="$(sed -n 's/^E2B_ORCHESTRATOR_VERSION=\(v[^ #]*\).*/\1/p' compose/.env)"
  [ -n "$orch_tag" ]
  min=v0.16.202610201713
  lowest="$(printf '%s\n%s\n' "$min" "$orch_tag" | sort -V | head -1)"
  if [ "$lowest" != "$min" ]; then
    echo "E2B_ORCHESTRATOR_VERSION is $orch_tag; CREATE_MEMORY_REFUSAL is read from orchestrator build $min on" >&2
    return 1
  fi
}

# With CREATE_HUGEPAGE_ADMISSION on, which compose.yaml sets, an orchestrator
# older than the build of 2026-11-10 counts a start's guest memory twice from
# the moment the start maps it until the start ends, and refuses creates the
# pool has room for. The pin must not slide back below that build. A release
# and an auto-deploy build of one minor do not sort by age, so each has its
# own floor: v0.30.0 is the last release without the fix, and a build, which
# carries its commit after a hyphen, is held to its build stamp.
@test "orchestrator pin is at least the build that counts a start's hugepages once" {
  grep -q 'CREATE_HUGEPAGE_ADMISSION: "true"' compose/compose.yaml
  orch_tag="$(sed -n 's/^E2B_ORCHESTRATOR_VERSION=\(v[^ #]*\).*/\1/p' compose/.env)"
  [ -n "$orch_tag" ]
  case "$orch_tag" in
    *-*) min=v0.30.202611101738 ;;
    *) min=v0.30.1 ;;
  esac
  lowest="$(printf '%s\n%s\n' "$min" "$orch_tag" | sort -V | head -1)"
  if [ "$lowest" != "$min" ]; then
    echo "E2B_ORCHESTRATOR_VERSION is $orch_tag; a start's hugepages are counted once from orchestrator build v0.30.202611101738 on, and in every release after v0.30.0" >&2
    return 1
  fi
}

# MAX_SANDBOXES_PER_NODE, MAX_STARTING_INSTANCES_PER_NODE and
# NETWORK_REUSED_SLOTS_POOL_SIZE, which compose.yaml hands the orchestrator
# from .env, are read from the orchestrator build of 2026-11-11 on. An older
# pin ignores all three and keeps 200, 3 and 100 whatever .env says, so the
# pin must not slide back below that build. The two floors are the ones of the
# test above: v0.30.0 is the last release that does not read them.
@test "orchestrator pin is at least the build that reads the node limits" {
  # shellcheck disable=SC2016  # compose's own ${...} is matched literally
  grep -qF 'MAX_SANDBOXES_PER_NODE: ${MAX_SANDBOXES_PER_NODE:-}' compose/compose.yaml
  orch_tag="$(sed -n 's/^E2B_ORCHESTRATOR_VERSION=\(v[^ #]*\).*/\1/p' compose/.env)"
  [ -n "$orch_tag" ]
  case "$orch_tag" in
    *-*) min=v0.30.202611110256 ;;
    *) min=v0.30.1 ;;
  esac
  lowest="$(printf '%s\n%s\n' "$min" "$orch_tag" | sort -V | head -1)"
  if [ "$lowest" != "$min" ]; then
    echo "E2B_ORCHESTRATOR_VERSION is $orch_tag; the node limits are read from orchestrator build v0.30.202611110256 on, and in every release after v0.30.0" >&2
    return 1
  fi
}

# A network slot pool above 100, which under Compose a raised sandbox limit
# sets, stops tearing slots down 20 seconds into the orchestrator's shutdown.
# Before build v0.30.202611112209 that held only for the slots in the pool:
# the ones still on their way back to it were torn down without a limit, and
# stopping a busy node could run past the shutdown budget. The guide describes
# the stop as covering both, so the pin must not slide back below that build.
@test "orchestrator pin is at least the build that bounds slots still returning at a stop" {
  # shellcheck disable=SC2016  # compose's own ${...} is matched literally
  grep -qF 'NETWORK_REUSED_SLOTS_POOL_SIZE: ${NETWORK_REUSED_SLOTS_POOL_SIZE:-${MAX_SANDBOXES_PER_NODE:-0}}' compose/compose.yaml
  orch_tag="$(sed -n 's/^E2B_ORCHESTRATOR_VERSION=\(v[^ #]*\).*/\1/p' compose/.env)"
  [ -n "$orch_tag" ]
  case "$orch_tag" in
    *-*) min=v0.30.202611112209 ;;
    *) min=v0.30.1 ;;
  esac
  lowest="$(printf '%s\n%s\n' "$min" "$orch_tag" | sort -V | head -1)"
  if [ "$lowest" != "$min" ]; then
    echo "E2B_ORCHESTRATOR_VERSION is $orch_tag; slots still returning at a stop are bounded from orchestrator build v0.30.202611112209 on, and in every release after v0.30.0" >&2
    return 1
  fi
}

# The whole tag, not the SemVer prefix: an auto-deploy tag carries the commit
# after a hyphen, and two images from different commits must not compare equal.
# The scripts an install runs come from the tools image, never from the
# checkout. The launcher's check of the node limits and host-setup's
# neighbour-table thresholds are in it from the build of 2026-11-11 on, and
# compose.yaml hands the orchestrator limits that rely on both. v0.30.0 is the
# last release without them.
@test "tools image pin is at least the build whose scripts handle the node limits" {
  tools_tag="$(sed -n 's/^E2B_TOOLS_IMAGE=[^ #]*:\(v[^ #]*\).*/\1/p' compose/.env)"
  [ -n "$tools_tag" ]
  case "$tools_tag" in
    *-*) min=v0.30.202611111922 ;;
    *) min=v0.30.1 ;;
  esac
  lowest="$(printf '%s\n%s\n' "$min" "$tools_tag" | sort -V | head -1)"
  if [ "$lowest" != "$min" ]; then
    echo "E2B_TOOLS_IMAGE is at $tools_tag; its scripts handle the node limits from build v0.30.202611111922 on, and in every release after v0.30.0" >&2
    return 1
  fi
}

# ready calls usage-report.sh from the tools image, never from the checkout.
# The script, as the reference guide describes it, is in the image from build
# v0.32.202612170507 on. v0.32.0 is the last release without it.
@test "tools image pin is at least the build that carries usage-report.sh" {
  grep -q 'usage-report.sh run' compose/compose.yaml
  tools_tag="$(sed -n 's/^E2B_TOOLS_IMAGE=[^ #]*:\(v[^ #]*\).*/\1/p' compose/.env)"
  [ -n "$tools_tag" ]
  case "$tools_tag" in
    *-*) min=v0.32.202612170507 ;;
    *) min=v0.32.1 ;;
  esac
  lowest="$(printf '%s\n%s\n' "$min" "$tools_tag" | sort -V | head -1)"
  if [ "$lowest" != "$min" ]; then
    echo "E2B_TOOLS_IMAGE is at $tools_tag; usage-report.sh, as the reference guide describes it, is in the image from build v0.32.202612170507 on, and in every release after v0.32.0" >&2
    return 1
  fi
}

@test "api and db-migrator pins move together" {
  api_tag="$(sed -n 's/^E2B_API_IMAGE=.*:\(v[^ #]*\).*/\1/p' compose/.env)"
  mig_tag="$(sed -n 's/^E2B_DB_MIGRATOR_IMAGE=.*:\(v[^ #]*\).*/\1/p' compose/.env)"
  [ -n "$api_tag" ]
  [ "$api_tag" = "$mig_tag" ]
}

# The three stack images are named in three places that no single edit keeps in
# step: docker-bake.hcl builds them into REGISTRY_PREFIX, compose/.env pins them
# for the Compose and Terraform shapes, and kubernetes/kustomization.yaml
# repeats the same pins for the Kubernetes shape. A registry repository renamed
# in the bake file alone publishes the images somewhere the two installs do not
# pull from, and a tag bumped in one install file alone runs two shapes on
# different code. These are the tests that read all three files together.

# The three stack-image variables, in the order the two install files list them.
STACK_VARS=(E2B_TOOLS_IMAGE E2B_NODE_E2B_IMAGE E2B_SEED_IMAGE)

# env_pin <variable>: the value compose/.env assigns it, without the trailing
# release marker comment the stack-image lines carry.
env_pin() {
  sed -n "s|^$1=\([^ #]*\).*|\1|p" compose/.env
}

# k8s_pin <variable>: the newName:newTag the kustomization gives that image
# name. newName sorts before newTag, so the last name seen is this entry's.
k8s_pin() {
  awk -v want="$1" '
    /^ *- name: / { entry = $3 }
    /^ *newName: / { name = $2 }
    /^ *newTag: / { if (entry == want) print name ":" $2 }
  ' kubernetes/kustomization.yaml
}

# bake_repository: the one registry repository docker-bake.hcl defaults to.
bake_repository() {
  sed -n 's|^ *default *= *"us-docker\.pkg\.dev/e2b-artifacts/\([^"/]*\)" *$|\1|p' docker-bake.hcl
}

@test "docker-bake.hcl declares exactly one registry repository" {
  run bake_repository
  [ "$status" -eq 0 ]
  [ "$(printf '%s\n' "$output" | grep -c .)" -eq 1 ]
}

@test "the three stack-image pins name the registry repository the bake builds into" {
  local repository var pin
  repository="$(bake_repository)"
  [ -n "$repository" ]
  for var in "${STACK_VARS[@]}"; do
    for pin in "$(env_pin "$var")" "$(k8s_pin "$var")"; do
      case "$pin" in
        "us-docker.pkg.dev/e2b-artifacts/${repository}/"*:*) ;;
        *)
          echo "$var pins '$pin'; docker-bake.hcl builds into us-docker.pkg.dev/e2b-artifacts/$repository" >&2
          return 1
          ;;
      esac
    done
  done
}

@test "each compose/.env stack pin equals its kustomization counterpart" {
  local var env k8s
  for var in "${STACK_VARS[@]}"; do
    env="$(env_pin "$var")"
    k8s="$(k8s_pin "$var")"
    [ -n "$env" ] || { echo "compose/.env has no $var" >&2; return 1; }
    [ -n "$k8s" ] || { echo "kubernetes/kustomization.yaml has no $var entry" >&2; return 1; }
    if [ "$env" != "$k8s" ]; then
      echo "$var is $env in compose/.env and $k8s in kubernetes/kustomization.yaml" >&2
      return 1
    fi
  done
}

@test "the two install files pin all three stack images and no others into that repository" {
  local repository
  repository="$(bake_repository)"
  [ "$(grep -cE "^[A-Z0-9_]+=us-docker\.pkg\.dev/e2b-artifacts/${repository}/" compose/.env)" -eq 3 ]
  [ "$(grep -cE "^ *newName: us-docker\.pkg\.dev/e2b-artifacts/${repository}/" kubernetes/kustomization.yaml)" -eq 3 ]
}

@test "the three stack images carry the same tag" {
  local var pin tag first=""
  for var in "${STACK_VARS[@]}"; do
    pin="$(env_pin "$var")"
    [ -n "$pin" ] || { echo "compose/.env has no $var" >&2; return 1; }
    tag="${pin##*:}"
    if [ -z "$first" ]; then first="$tag"; continue; fi
    if [ "$tag" != "$first" ]; then
      echo "$var is tagged $tag, the first stack image $first; the three move together" >&2
      return 1
    fi
  done
}

# The dashboard image has its own release line outside the group, so its pin
# carries no release marker and is bumped by hand.
@test "the dashboard pin is in both install files and equal" {
  local env k8s
  env="$(env_pin E2B_DASHBOARD_IMAGE)"
  k8s="$(k8s_pin E2B_DASHBOARD_IMAGE)"
  [ -n "$env" ] || { echo "compose/.env has no E2B_DASHBOARD_IMAGE" >&2; return 1; }
  [ -n "$k8s" ] || { echo "kubernetes/kustomization.yaml has no E2B_DASHBOARD_IMAGE entry" >&2; return 1; }
  [ "$env" = "$k8s" ] || { echo "E2B_DASHBOARD_IMAGE is $env in compose/.env and $k8s in kubernetes/kustomization.yaml" >&2; return 1; }
}

@test "the dashboard pin carries no release marker" {
  grep -qE '^E2B_DASHBOARD_IMAGE=us-docker\.pkg\.dev/e2b-artifacts/dashboard/dashboard:v[0-9]+\.[0-9]+\.[0-9]+$' compose/.env
  grep -A2 '^  - name: E2B_DASHBOARD_IMAGE$' kubernetes/kustomization.yaml | grep -qE 'newTag: v[0-9]+\.[0-9]+\.[0-9]+$'
}
