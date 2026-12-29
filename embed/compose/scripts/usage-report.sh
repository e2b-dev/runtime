#!/usr/bin/env bash
# usage-report: the one small usage report a day that an install sends to
# E2B. `init` records at an install's first start whether it reports, `run`
# sends a report when one is due, and `on` and `off` change that choice in
# place, with no restart. Every field of the report is listed in
# docs/REFERENCE.md, "Usage report".
# The `set` is guarded because tests source this file for its functions
# (UR_NO_MAIN=1), the shape the other scripts here use.
if [ -z "${UR_NO_MAIN:-}" ]; then set -euo pipefail; fi

# What a report says of itself and where it goes. The version stays three
# numbers with dots: the endpoint stores a version in no other form.
UR_VERSION=1.0.0 UR_TYPE=dev.e2b.embed.usage_report UR_URL=https://telemetry.e2b.dev/v1/events

# Test hooks, each a path that a test points elsewhere: the state directory,
# the SDK file that `ready` writes, /proc and the DMI directory.
UR_STATE="${UR_STATE:-/run/e2b/usage-report}"
UR_SDK_ENV="${UR_SDK_ENV:-/run/e2b/sdk.env}"
UR_PROC="${UR_PROC:-/proc}"
UR_DMI="${UR_DMI:-/sys/class/dmi/id}"

ur_log() { printf 'usage-report: %s\n' "$*"; }

# Times come from bash's own printf, not from `date`: turning seconds into a
# day takes one flag in GNU date and another in BSD date.
ur_now() { printf '%(%s)T\n' -1; }
ur_utc_day() { TZ=UTC printf '%(%F)T\n' "$1"; }

# ur_write <file> <content>: a state file is replaced whole or not at all, and
# only its owner can read it. A write that fails leaves no temp file behind.
# A directory in the state file's place is a failure: `mv` would put the new
# file inside it and report success. `-f` keeps `mv` from asking on a terminal.
ur_write() {
  local tmp="$UR_STATE/$1.$$"
  (umask 077 && mkdir -p "$UR_STATE" && [ ! -d "$UR_STATE/$1" ] && printf '%s\n' "$2" > "$tmp" && mv -f "$tmp" "$UR_STATE/$1") ||
    { rm -f "$tmp"; return 1; }
}

# The switch is read from its file every time. Anything but the one word `on`
# is off, a missing file included.
ur_switch() {
  if [ "$(cat "$UR_STATE/switch" 2>/dev/null)" = on ]; then echo on; else echo off; fi
}

# The command that turns the report off in place. A Terraform install runs
# the Compose stack, so it shares that command.
ur_off_command() {
  if [ "${E2B_USAGE_SHAPE:-}" = kubernetes ]; then
    echo "kubectl -n e2b exec e2b-0 -c ready -- bash /opt/e2b/scripts/usage-report.sh off"
  else
    echo "docker compose exec ready bash /opt/e2b/scripts/usage-report.sh off"
  fi
}

# init: the start-time off and the first verdict. It has to run before the
# install first writes its SDK file.
# At any start, an E2B_USAGE_REPORT that is neither empty nor the one word
# `on` is written to the switch as off, so it holds once the setting is gone.
# A switch that exists is otherwise left alone: a start-time `on` never lifts
# a recorded off, only the on command does.
# With no switch, the install is on when the setting is `on`, or is empty and
# the distribution is `e2b`: a next-due and a first-hour left behind are
# removed first, so that the first hour starts again. Otherwise off is
# recorded. The SDK file decides only from when an install that is turned on
# this way reports: no day that starts before on-since is sent. With no SDK
# file the install has not been ready before, and its on-since is the start of
# the current UTC day, so that this first day is sent. An SDK file means the
# install has been ready with no choice recorded: it ran before it had this
# script, or its first start with it could not write the switch. Its on-since
# is now, so it reports no day that began before this start.
# A first verdict that cannot be recorded leaves no switch, which reads as
# off. When a start-time off cannot be written, and no switch exists that
# reads off, the switch is left empty, not missing: an empty switch reads as
# off too, and an install with no switch is decided again at its next start.
# When that fails too, a line says whether the install is still on, or is off
# only while the setting says so. The switch is emptied with `true >`, not
# `: >`: in bash's POSIX mode a failed redirection on `:` ends the shell at
# once. The braces send that redirection's own error to /dev/null: a `2>`
# written after it would come too late.
# Every start then prints the notice when the install is on, and one line with
# the on command when it is off. A command that fails while printing either is
# passed over, so init returns 0 in every case.
ur_init() {
  local setting="${E2B_USAGE_REPORT:-}" since cmd
  if [ -n "$setting" ] && [ "$setting" != on ]; then
    if ! ur_write switch off && ! { [ -e "$UR_STATE/switch" ] && [ "$(ur_switch)" = off ]; } &&
      ! { true > "$UR_STATE/switch"; } 2>/dev/null; then
      if [ "$(ur_switch)" = on ]; then
        ur_log "off could not be recorded and the switch could not be emptied: this install is still ON"
      else
        ur_log "off could not be recorded: this install is off only while E2B_USAGE_REPORT says so"
      fi
    fi
  elif [ ! -e "$UR_STATE/switch" ]; then
    if [ "$setting" = on ] || { [ -z "$setting" ] && [ "${E2B_USAGE_DISTRIBUTION:-}" = e2b ]; }; then
      since="$(ur_now)"
      if [ ! -e "$UR_SDK_ENV" ]; then since="$((since - since % 86400))"; fi
      rm -f "$UR_STATE/next-due" "$UR_STATE/first-hour" && ur_write on-since "$since" && ur_write switch on
    else
      ur_write switch off
    fi
  fi || true
  cmd="$(ur_off_command)"
  if [ "$(ur_switch)" = on ]; then
    ur_notice
  else
    ur_log "off. No usage report is sent. Turn it on, with no restart:  ${cmd% off} on"
  fi || true
  return 0
}

# The on and off commands. `on` on an install that is off records the moment
# in on-since, removes the schedule and a stop mark, then writes the switch.
# On an install that is on it removes only a stop mark. A stop mark is the
# file `stopped`, whatever it holds. `off` writes the switch. When that write
# fails on an install that is on, the switch is emptied when it can be, and
# the install is off. When it cannot be emptied either, the install is still
# on. A line says which of the two it is, and the command returns 1 for both.
ur_set() {
  if [ "$1" = off ]; then
    if ! ur_write switch off; then
      if [ "$(ur_switch)" = on ]; then
        if true > "$UR_STATE/switch"; then
          ur_log "off could not be recorded, so the switch was emptied: nothing is sent"
        else
          ur_log "off could not be recorded and the switch could not be emptied: this install is still ON"
        fi
      fi
      return 1
    fi
  elif [ "$(ur_switch)" = on ]; then
    rm -f "$UR_STATE/stopped" || return 1
  else
    ur_write on-since "$(ur_now)" || return 1
    rm -f "$UR_STATE/next-due" "$UR_STATE/first-hour" "$UR_STATE/stopped" || return 1
    ur_write switch on || return 1
  fi
  ur_log "$1"
}

# ur_hex <bytes>: that many random bytes, in lowercase hex.
ur_hex() { head -c "$1" /dev/urandom | od -An -tx1 | tr -d ' \n'; }

# ur_pair <id> <secret>: sets UR_INSTALL_ID and UR_SECRET when both values are
# well formed, 16 and 32 bytes in lowercase hex. It sets both or neither.
ur_pair() {
  [[ "$1" =~ ^[0-9a-f]{32}$ && "$2" =~ ^[0-9a-f]{64}$ ]] || return 1
  UR_INSTALL_ID="$1" UR_SECRET="$2"
}

# The install ID and its secret are one pair, made together and replaced
# together: a secret is of use only with the ID it was made with. Both come
# from the environment when both are well formed there, which lets an install
# keep its identity when its machine is replaced, and the identity file is
# then not written. Otherwise both come from that file, and a file that is
# missing or damaged gets two new values in one write. It fails when it can
# neither read a pair nor write one.
ur_identity() {
  local id secret file="$UR_STATE/identity"
  ur_pair "${E2B_USAGE_INSTALL_ID:-}" "${E2B_USAGE_SECRET:-}" && return
  ur_pair "$(sed -n 's/^install_id=//p' "$file" 2>/dev/null)" \
    "$(sed -n 's/^secret=//p' "$file" 2>/dev/null)" && return
  id="$(ur_hex 16)" secret="$(ur_hex 32)"
  ur_write identity "install_id=$id"$'\n'"secret=$secret" && ur_pair "$id" "$secret"
}

# The boot clock: the kernel's boot ID and the whole seconds since that boot.
# Setting the wall clock does not move it.
ur_boot_clock() {
  local id up
  read -r id < "$UR_PROC/sys/kernel/random/boot_id" && read -r up _ < "$UR_PROC/uptime" &&
    echo "$id ${up%.*}"
}

# The stop mark stops only the report type and the script version it names.
ur_stopped() { [ "$(cat "$UR_STATE/stopped" 2>/dev/null)" = "$UR_TYPE $UR_VERSION" ]; }

# Whether a report is due. No report is due while the switch is off, or while
# the stop mark names this report type and script version.
# With no next-due, the first report is due one hour after the first check.
# first-hour holds the boot clock of that check, and the hour is counted on
# that clock, so a wall clock set forward cannot shorten it. When first-hour is
# missing, holds no number or names another boot ID, as after a reboot, the
# hour starts at this check. A first-hour that cannot be written prints
# nothing. While the boot clock cannot be read, no first report is due and
# first-hour is left as it is.
# With next-due, a report is due from the time that file holds. It is also due
# when the file holds no number, and when its time is more than 87,000 seconds
# ahead: no next-due is written that far ahead, so the clock was set back.
ur_due() {
  local now due boot up start_boot start_up
  if [ "$(ur_switch)" != on ] || ur_stopped; then return 1; fi
  if due="$(cat "$UR_STATE/next-due" 2>/dev/null)"; then
    now="$(ur_now)"
    ! [ "$due" -gt "$now" ] 2>/dev/null || [ "$due" -gt "$((now + 87000))" ]
  else
    read -r boot up <<< "$(ur_boot_clock 2>/dev/null)"
    if ! [[ "$up" =~ ^[0-9]+$ ]]; then return 1; fi
    read -r start_boot start_up <<< "$(cat "$UR_STATE/first-hour" 2>/dev/null)"
    if [ "$start_boot" != "$boot" ] || ! [[ "$start_up" =~ ^[0-9]+$ ]]; then
      ur_write first-hour "$boot $up" 2>/dev/null
      return 1
    fi
    [ "$((up - 3600))" -ge "$start_up" ]
  fi
}

# The stamp: next-due is a day from now plus a random delay of under ten
# minutes. The delay is in the stamp, so the script never waits for it.
# ur_stamp succeeds only when next-due then holds the value it wrote: a stamp
# that is not there after its write would leave the install due at every pass.
ur_stamp() {
  local due="$(($(ur_now) + 86400 + RANDOM % 600))"
  ur_write next-due "$due" && [ "$(cat "$UR_STATE/next-due" 2>/dev/null)" = "$due" ]
}

# ur_days <first>: the days a report carries, oldest first, one per line as
# `YYYY-MM-DD <partial>`. They are the complete UTC days from six back to
# yesterday that are not listed in the file `delivered`. The first report
# after a switch-on, for which <first> is 1, adds the current day so far, as
# partial. No day that starts before on-since is carried: an install reports
# nothing from before it was switched on. An on-since that is missing or is
# not a number is replaced by now. One that is later than now is left alone:
# the clock may be behind, and moving on-since back would let days from before
# the switch-on be carried. In both cases no day is carried.
ur_days() {
  local now since today start day i
  now="$(ur_now)"
  since="$(cat "$UR_STATE/on-since" 2>/dev/null)" || true
  if ! [ "$since" -le "$now" ] 2>/dev/null; then
    [ "$since" -gt "$now" ] 2>/dev/null || ur_write on-since "$now"
    return
  fi
  today="$((now - now % 86400))"
  for i in 6 5 4 3 2 1; do
    start="$((today - i * 86400))"
    day="$(ur_utc_day "$start")"
    [ "$start" -lt "$since" ] || grep -qxF "$day" "$UR_STATE/delivered" 2>/dev/null || echo "$day false"
  done
  if [ "$1" = 1 ] && [ "$today" -ge "$since" ]; then echo "$(ur_utc_day "$today") true"; fi
}

# ur_query: runs the SQL on its standard input in the install's own ClickHouse
# and prints the answer. The user and the password are the fixed ones that
# every install creates its ClickHouse with. With wait_end_of_query,
# ClickHouse answers only once the query has ended, so a query that fails
# part-way is an HTTP error, which --fail turns into a failure, and never part
# of an answer. `-q`, as curl's first argument, keeps it from reading a config
# file, and `--noproxy` keeps a proxy setting of the environment away from
# this local call.
ur_query() {
  curl -q --noproxy 127.0.0.1 --silent --show-error --fail --max-time 4 --user clickhouse:clickhouse --data-binary @- \
    'http://127.0.0.1:8123/?database=default&wait_end_of_query=1'
}

# ur_day_json <YYYY-MM-DD> <true|false>: one UTC day's entry of the report, as
# one line of JSON. The second argument is its `partial`. Three queries count
# the day, each with a limit on its time, its threads and its memory. A day is
# left out whole, with no entry printed and a non-zero return, when a query
# fails or answers anything but plain numbers. The day after comes from jq:
# bash's printf turns seconds into a day, not a day into seconds.
ur_day_json() {
  local end bounds limits events peak usage creates resumes teams vcpu memory
  local count='(0|[1-9][0-9]*)' hours='(0|[1-9][0-9]*)(\.[0-9]+)?' tab=$'\t'
  end="$(jq -rn --arg day "$1" '$day | strptime("%Y-%m-%d") | mktime + 86400 | strftime("%Y-%m-%d")')" || return 1
  bounds="timestamp >= toDateTime64('$1 00:00:00', 9, 'UTC') AND timestamp < toDateTime64('$end 00:00:00', 9, 'UTC')"
  limits="SETTINGS max_execution_time = 3, max_threads = 2, max_memory_usage = 268435456 FORMAT TSV"
  events="$(ur_query <<< "
    SELECT countIf(type = 'sandbox.lifecycle.created'), countIf(type = 'sandbox.lifecycle.resumed')
    FROM sandbox_events
    WHERE $bounds
    $limits")" || return 1
  # Peak running: each execution from the start of its first row of the day to
  # its last row of the day, a start counted before an end at the same instant.
  # A row covers the interval before its timestamp, so a sandbox that runs
  # across midnight counts from the start of the day. At the day's end it
  # counts up to its last row of the day, at most one sampling interval early:
  # the row that closes that interval is in the next day.
  peak="$(ur_query <<< "
    WITH spans AS (
      SELECT sandbox_execution_id, min(timestamp - toIntervalMicrosecond(interval_us)) AS first_seen, max(timestamp) AS last_seen
      FROM sandbox_host_stats
      WHERE sandbox_type = 'sandbox'
        AND $bounds
      GROUP BY sandbox_execution_id)
    SELECT ifNull(max(running), 0) FROM (
      SELECT sum(delta) OVER (ORDER BY t ASC, delta DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running
      FROM (SELECT first_seen AS t, toInt64(1) AS delta FROM spans UNION ALL SELECT last_seen AS t, toInt64(-1) AS delta FROM spans))
    $limits")" || return 1
  # Teams with a sandbox running, vCPU-hours and memory GiB-hours allocated.
  usage="$(ur_query <<< "
    SELECT uniqExact(sandbox_team_id),
           round(sum(toFloat64(sandbox_vcpu_count) * interval_us) / 3.6e9, 3),
           round(sum(toFloat64(sandbox_memory_mb) / 1024 * interval_us) / 3.6e9, 3)
    FROM sandbox_host_stats
    WHERE sandbox_type = 'sandbox'
      AND $bounds
    $limits")" || return 1
  # Each answer is one line of plain numbers, written as JSON writes them. A
  # null, a sign, an exponent, a leading zero, an empty field or a second line
  # leaves the day out.
  [[ "$events" =~ ^${count}${tab}${count}$ && "$peak" =~ ^${count}$ &&
    "$usage" =~ ^${count}${tab}${hours}${tab}${hours}$ ]] || return 1
  IFS=$'\t' read -r creates resumes <<< "$events"
  IFS=$'\t' read -r teams vcpu memory <<< "$usage"
  printf '{"day":"%s","partial":%s,"creates":%s,"resumes":%s,"peak_running":%s,"teams":%s,"vcpu_hours":%s,"memory_gib_hours":%s}\n' \
    "$1" "$2" "$creates" "$resumes" "$peak" "$teams" "$vcpu" "$memory"
}

# ur_band <cores|memory> <whole number>: the size band that number falls in. A
# report carries the band, never the number. Cores: 1-8, 9-16, 17-32, 33-64,
# 65-128, 129+. Memory in GiB: 1-16, 17-32, 33-64, 65-128, 129-256, 257-512,
# 513+.
ur_band() {
  local low=1 top tops=(8 16 32 64 128)
  if [ "$1" = memory ]; then tops=(16 32 64 128 256 512); fi
  for top in "${tops[@]}"; do
    if [ "$2" -le "$top" ]; then echo "$low-$top"; return; fi
    low="$((top + 1))"
  done
  echo "$low+"
}

# ur_machine: what a report says of the machine, set as UR_ARCH, UR_CORES,
# UR_MEMORY_GIB, UR_HUGEPAGES_GIB and UR_CLOUD. Cores and memory are bands,
# the memory rounded up to a whole GiB first. The hugepage pool is the page
# count times the page size, in GiB, rounded down.
# The cloud is E2B_USAGE_CLOUD when that is `aws`, `gcp` or `azure`, and no
# other value of it is ever sent. Otherwise it comes from the machine's
# firmware strings in the DMI directory, as read on real instances: a
# sys_vendor of `Amazon EC2` is `aws`, on metal and on virtual instances; a
# product_name of `Google Compute Engine` is `gcp`; and a chassis_asset_tag
# of `7783-7084-3265-9085-8269-3286-77` is `azure`, the tag because the
# vendor and the product name there do not name the cloud. A string must match
# whole. Any other machine is `other`, and `unknown` when the vendor string
# cannot be read. The strings themselves are never sent.
ur_machine() {
  local key value memory=0 pages=0 size=0 vendor=''
  while read -r key value _; do
    # Bash would evaluate any other text as an expression.
    [[ "$value" =~ ^[0-9]+$ ]] || continue
    case "$key" in
      MemTotal:) memory="$value" ;;
      HugePages_Total:) pages="$value" ;;
      Hugepagesize:) size="$value" ;;
    esac
  done < "$UR_PROC/meminfo"
  case "$(uname -m)" in
    x86_64) UR_ARCH=amd64 ;;
    aarch64) UR_ARCH=arm64 ;;
    *) UR_ARCH=other ;;
  esac
  UR_CORES="$(ur_band cores "$(nproc)")"
  UR_MEMORY_GIB="$(ur_band memory "$(((memory + 1048575) / 1048576))")"
  UR_HUGEPAGES_GIB="$((pages * size / 1048576))"
  case "${E2B_USAGE_CLOUD:-}" in
    aws | gcp | azure) UR_CLOUD="$E2B_USAGE_CLOUD" ;;
    *)
      if ! vendor="$(cat "$UR_DMI/sys_vendor" 2>/dev/null)"; then
        UR_CLOUD=unknown
      elif [ "$vendor" = 'Amazon EC2' ]; then
        UR_CLOUD=aws
      elif [ "$(cat "$UR_DMI/product_name" 2>/dev/null)" = 'Google Compute Engine' ]; then
        UR_CLOUD=gcp
      elif [ "$(cat "$UR_DMI/chassis_asset_tag" 2>/dev/null)" = '7783-7084-3265-9085-8269-3286-77' ]; then
        UR_CLOUD=azure
      else
        UR_CLOUD=other
      fi
      ;;
  esac
}

# ur_tag <image name>: the tag of an image name, and nothing when the name has
# none. A digest after `@` is dropped first. With no tag, the text after the
# last `:` is the whole name, or a registry's port and a path, and a report
# never carries a registry's name.
ur_tag() {
  local name="${1%%@*}" tag
  tag="${name##*:}"
  if [[ "$name" == *:* && "$tag" != */* ]]; then echo "$tag"; fi
}

# ur_document <event id> <days JSON array>: the report, as one line of JSON.
# It carries the install ID that ur_identity set and the machine values that
# ur_machine set, and never the secret. The build and the API are each the tag
# of its image, named in E2B_USAGE_BUILD_IMAGE and E2B_USAGE_API_IMAGE, and
# empty when the image is named without one.
# E2B_USAGE_ORG_DOMAIN is left out when it is empty. The node's sandbox limit
# is sent only when MAX_SANDBOXES_PER_NODE is a whole number above zero of at
# most 18 digits, the form orchestrator-launch.sh requires of it, and without
# its leading zeros: JSON has no number that starts with a zero. Nothing in
# the document says whether reporting was chosen or left at its default.
ur_document() {
  local build="${E2B_USAGE_BUILD_IMAGE:-}" api="${E2B_USAGE_API_IMAGE:-}" max_sandboxes=null
  if [[ "${MAX_SANDBOXES_PER_NODE:-}" =~ ^0*([1-9][0-9]{0,17})$ ]]; then max_sandboxes="${BASH_REMATCH[1]}"; fi
  jq -cn --arg type "$UR_TYPE" --arg id "$1" --arg install_id "$UR_INSTALL_ID" \
    --arg build "$(ur_tag "$build")" --arg api "$(ur_tag "$api")" \
    --arg shape "${E2B_USAGE_SHAPE:-}" --arg distribution "${E2B_USAGE_DISTRIBUTION:-}" \
    --arg org_domain "${E2B_USAGE_ORG_DOMAIN:-}" \
    --arg arch "$UR_ARCH" --arg cores "$UR_CORES" --arg memory_gib "$UR_MEMORY_GIB" --arg cloud "$UR_CLOUD" \
    --argjson hugepages_gib "$UR_HUGEPAGES_GIB" --argjson days "$2" --argjson max_sandboxes "$max_sandboxes" '
    {specversion: "1.0", type: $type, source: "embed", id: $id,
     data: ({schema: 1, install_id: $install_id,
        embed: ({build: $build, api: $api, shape: $shape, distribution: $distribution}
                + if $org_domain == "" then {} else {org_domain: $org_domain} end),
        machine: {arch: $arch, cores: $cores, memory_gib: $memory_gib, hugepages_gib: $hugepages_gib, cloud: $cloud}}
       + if $max_sandboxes == null then {} else {limits: {max_sandboxes: $max_sandboxes}} end
       + {days: $days})}'
}

# ur_post: sends the document on its standard input in one POST and prints the
# status of the answer, 000 when there is none, and nothing else. It waits at
# most 10 seconds, never tries again and follows no redirect. `-q`, as curl's
# first argument, keeps it from reading a config file, which could add a
# retry, a redirect or a line that shows the secret.
# The secret is an argument of curl, which other local users of the operator's
# own machine can read while curl runs. All it lets a sender do is continue
# this install's own history.
ur_post() {
  curl -q --silent --max-time 10 --request POST \
    --header 'Content-Type: application/json' \
    --header "Authorization: Bearer $UR_SECRET" \
    --user-agent "e2b-embed-usage-report/$UR_VERSION" \
    --data-binary @- --output /dev/null --write-out '%{http_code}' \
    "$UR_URL"
}

# The notice. Four lines say that a report goes out once a day, where it goes
# and when the next one leaves, how to turn it off in place, and where every
# field is explained. Then comes the document: this machine's values, an event
# ID of its own and the current day so far. That day is there only when
# ur_days would carry it in a first report: a day that began before on-since
# is never sent, so the document does not show it.
# The four lines are printed first, and no step before them can fail. A
# next-due that holds no number prints as the first minute of 1970: that time
# has passed, and such a stamp counts as due. The document is left out when it
# cannot be built, and its day when the day's queries fail. Those queries
# print no error line here: an install can start before its ClickHouse does.
# When the stop mark names this report type and script version, the notice is
# one line that says so and gives the on command.
ur_notice() {
  local cmd due day when="The first one leaves no sooner than one hour after the report was turned on."
  cmd="$(ur_off_command)"
  if ur_stopped; then
    ur_log "STOPPED by E2B. This script version sends nothing. A newer release, or the on command, starts it again:  ${cmd% off} on"
    return
  fi
  if due="$(cat "$UR_STATE/next-due" 2>/dev/null)"; then
    when="The next one leaves at $(TZ=UTC printf '%(%F %H:%M)T' "$due" 2>/dev/null || true) UTC, or at once if that time has passed."
  fi
  ur_log "ON. Once a day this install sends E2B the document below, and nothing else."
  ur_log "It goes to $UR_URL. $when"
  ur_log "Turn it off now, with no restart:  $cmd"
  ur_log 'Every field is explained in the reference guide, section "Usage report".'
  ur_identity || return 0
  ur_machine
  day="$(ur_days 1 | sed -n 's/ true$//p')"
  if [ -n "$day" ]; then day="$(ur_day_json "$day" true 2>/dev/null)" || true; fi
  ur_document "$(ur_hex 16)" "[$day]" | jq . || true
}

# One pass. It ends at once, printing and calling nothing, unless a report is
# due. A pass that goes on writes the stamp first, before any query and before
# the send, so an attempt that fails is not made again before the next day:
# when the stamp cannot be written, nothing is sent.
# The days are then collected, oldest first. A day whose queries fail is left
# out, and no day is started once the script has run for 30 seconds: those
# days come with a later report. $SECONDS is bash's own count of the seconds
# since the script started, and the script never sets it.
# The switch is read once more just before the send, so an off given during
# the pass still stops this report. An off and an on during the pass stop it
# too: the on command removes the stamp, so a stamp that is gone means that
# this report was built before that switch-on. The document is logged in one
# line, exactly as it is sent.
# The answer decides what is recorded. A 2xx adds the report's complete days
# to the file `delivered`, never a partial day, and that write leaves out the
# lines older than 7 days. A 410 writes the stop mark, which is the report
# type and the script version, and leaves the switch on. Any other answer
# records nothing, a redirect and no answer at all (000) included, and so does
# a write that fails: the days come with the next report.
ur_run() {
  local first=0 day partial entry days="" complete="" document code cutoff list
  local did="no day is marked delivered: its days come with the next report"
  ur_due || return 0
  if [ ! -e "$UR_STATE/next-due" ]; then first=1; fi
  if ! ur_stamp; then ur_log "the time of the next report could not be recorded, so nothing is sent"; return 0; fi
  if ! ur_identity; then ur_log "the install ID and its secret could be neither read nor written, so nothing is sent"; return 0; fi
  while read -r day partial; do
    if [ "$SECONDS" -le 30 ] && entry="$(ur_day_json "$day" "$partial")"; then
      days+="${days:+,}$entry"
      if [ "$partial" = false ]; then complete+="$day"$'\n'; fi
    fi
  done < <(ur_days "$first")
  ur_machine
  if ! document="$(ur_document "$(ur_hex 16)" "[$days]")"; then ur_log "the report could not be built, so nothing is sent"; return 0; fi
  # The on command removes the stamp. A stamp that is gone means an off and an
  # on during this pass, and this report was built before that switch-on.
  if [ "$(ur_switch)" != on ] || [ ! -e "$UR_STATE/next-due" ]; then ur_log "switched off during this pass, so nothing is sent"; return 0; fi
  ur_log "sending $document"
  code="$(ur_post <<< "$document")" || true
  case "$code" in
    2??)
      if [ -n "$complete" ]; then
        cutoff="$(ur_utc_day "$(($(ur_now) - 7 * 86400))")"
        list="$({ cat "$UR_STATE/delivered" 2>/dev/null; printf '%s' "$complete"; } | awk -v cutoff="$cutoff" '$0 >= cutoff')" &&
          ur_write delivered "$list" && did="its complete days are marked delivered"
      fi ;;
    410) ur_write stopped "$UR_TYPE $UR_VERSION" && did="stopped by E2B: this script version sends nothing more" ;;
  esac
  ur_log "answered $code, $did"
  return 0
}

main() {
  case "${1:-}" in
    init) ur_init ;;
    run) ur_run ;;
    on | off) ur_set "$1" ;;
    *) echo "usage: usage-report.sh init|run|on|off" >&2; return 2 ;;
  esac
}

if [ -z "${UR_NO_MAIN:-}" ]; then main "$@"; fi
