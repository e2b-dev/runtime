#!/usr/bin/env bats
# shellcheck disable=SC2030,SC2031  # bats runs each @test body in its own shell; a value a test changes is read back in that same shell
# shellcheck disable=SC2317,SC2329  # the stubs are for the sourced script to call; shellcheck sees no caller in this file, and an older shellcheck reports their bodies as unreachable
setup() {
  cd "$BATS_TEST_DIRNAME/.." || return 1
  export TZ=XXX13     # a zone 13 hours behind UTC, in the form that needs no zone files. The start of a UTC day and its noon both fall on the day before, and the script must still print UTC
  export UR_NO_MAIN=1 UR_STATE="$BATS_TEST_TMPDIR/state" UR_SDK_ENV="$BATS_TEST_TMPDIR/sdk.env"
  export UR_PROC="$BATS_TEST_TMPDIR/proc" UR_DMI="$BATS_TEST_TMPDIR/dmi"
  unset E2B_USAGE_REPORT E2B_USAGE_CLOUD E2B_USAGE_ORG_DOMAIN E2B_USAGE_INSTALL_ID E2B_USAGE_SECRET MAX_SANDBOXES_PER_NODE
  export E2B_USAGE_SHAPE=compose E2B_USAGE_DISTRIBUTION=e2b
  export E2B_USAGE_API_IMAGE=r/api:v0.30.202611111044-03a184d424b E2B_USAGE_BUILD_IMAGE=r/tools:v0.30.202611111922-12a3f24bd8a
  # shellcheck disable=SC1091
  source compose/scripts/usage-report.sh
  DAY=1796169600; NOW=$((DAY + 43200)); BOOT=a; UP=100     # 2026-12-02 12:00:00 UTC
  ur_now() { echo "$NOW"; }
  ur_boot_clock() { echo "$BOOT $UP"; }
  nproc() { echo 48; }
  export CURL_LOG="$BATS_TEST_TMPDIR/curl.log" CH="$BATS_TEST_TMPDIR/ch" BODY="$BATS_TEST_TMPDIR/body" STATUS=204
  mkdir -p "$BATS_TEST_TMPDIR/stub" "$CH" "$UR_PROC"
  printf '412\t37\n' > "$CH/events"; printf '96\n' > "$CH/peak"; printf '3\t1830.5\t3661\n' > "$CH/hours"
  printf 'MemTotal: 528000000 kB\nHugePages_Total: 204800\nHugepagesize: 2048 kB\n' > "$UR_PROC/meminfo"
  cat > "$BATS_TEST_TMPDIR/stub/curl" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$CURL_LOG"
in="$(cat)"
case "$*" in
  *127.0.0.1:8123*)
    case "$in" in *sandbox_events*) f=events ;; *OVER*) f=peak ;; *) f=hours ;; esac
    printf '%s\n' "$in" >> "$CH/sql"
    [ -f "$CH/$f" ] || exit 22
    cat "$CH/$f" ;;
  *)
    [ -s "$UR_STATE/next-due" ] && echo stamped >> "$CURL_LOG"
    printf '%s' "$in" > "$BODY"; printf '%s' "$STATUS"
    [ "$STATUS" != 000 ] || exit 7 ;;
esac
EOF
  chmod +x "$BATS_TEST_TMPDIR/stub/curl"
  export PATH="$BATS_TEST_TMPDIR/stub:$PATH"
}

@test "run exits at once when the switch is off and calls nothing" {
  ur_init >/dev/null; ur_set off >/dev/null; rm -f "$CURL_LOG"
  run ur_run
  [ "$status" -eq 0 ]; [ -z "$output" ]; [ ! -e "$CURL_LOG" ]
}
@test "init: an install that never wrote its SDK file is new, and on" {
  run ur_init
  [ "$(cat "$UR_STATE/switch")" = on ]; [ "$(cat "$UR_STATE/on-since")" = "$DAY" ]
  [[ "$output" == *"docker compose exec ready bash /opt/e2b/scripts/usage-report.sh off"* ]]
}
@test "init: an install that was ready before it had this script is on too, from this moment" {
  echo x > "$UR_SDK_ENV"; run ur_init
  [ "$(cat "$UR_STATE/switch")" = on ]; [ "$(cat "$UR_STATE/on-since")" = "$NOW" ]
  [[ "$output" == *"docker compose exec ready bash /opt/e2b/scripts/usage-report.sh off"* ]]
  [[ "$output" == *'"days": []'* ]]     # the notice's document holds no day: the current one began before the switch-on
  [ -z "$(ur_days 1)" ]
}
@test "an install from before stays off when the setting says off at its first start with this script" {
  echo x > "$UR_SDK_ENV"; E2B_USAGE_REPORT=off run ur_init; [ "$(cat "$UR_STATE/switch")" = off ]
  [[ "$output" == *"docker compose exec ready bash /opt/e2b/scripts/usage-report.sh on"* ]]
  ur_init >/dev/null; [ "$(ur_switch)" = off ]
  E2B_USAGE_REPORT=on ur_init >/dev/null; [ "$(ur_switch)" = off ]
  ur_set on >/dev/null; [ "$(ur_switch)" = on ]; [ "$(cat "$UR_STATE/on-since")" = "$NOW" ]
}
@test "init: a recorded choice survives later starts" {
  ur_init >/dev/null; echo x > "$UR_SDK_ENV"; ur_init >/dev/null
  [ "$(ur_switch)" = on ]; [ "$(cat "$UR_STATE/on-since")" = "$DAY" ]
}
@test "an off from the start-time setting holds after the setting is gone" {
  ur_init >/dev/null; E2B_USAGE_REPORT=off ur_init >/dev/null; ur_init >/dev/null
  [ "$(ur_switch)" = off ]
}
@test "a start-time on does not lift an off, the on command does" {
  ur_init >/dev/null; ur_set off >/dev/null; E2B_USAGE_REPORT=on ur_init >/dev/null
  [ "$(ur_switch)" = off ]
  ur_write next-due 1; ur_write stopped x; ur_set on >/dev/null
  [ "$(ur_switch)" = on ]; [ "$(cat "$UR_STATE/on-since")" = "$NOW" ]
  [ ! -e "$UR_STATE/next-due" ]; [ ! -e "$UR_STATE/stopped" ]
}
@test "on changes nothing on an install that is on, and lifts only a stop mark" {
  ur_init >/dev/null; ur_write next-due 5; NOW=$((NOW + 60)); ur_set on >/dev/null
  [ "$(cat "$UR_STATE/on-since")" = "$DAY" ]; [ "$(cat "$UR_STATE/next-due")" = 5 ]
  ur_write stopped x; ur_set on >/dev/null
  [ ! -e "$UR_STATE/stopped" ]; [ "$(cat "$UR_STATE/on-since")" = "$DAY" ]; [ "$(cat "$UR_STATE/next-due")" = 5 ]
}
@test "a distribution other than e2b starts off unless the setting says on" {
  E2B_USAGE_DISTRIBUTION=partner ur_init >/dev/null; [ "$(ur_switch)" = off ]
  rm -rf "$UR_STATE"; E2B_USAGE_DISTRIBUTION=partner E2B_USAGE_REPORT=on ur_init >/dev/null; [ "$(ur_switch)" = on ]
  rm -rf "$UR_STATE"; echo x > "$UR_SDK_ENV"; E2B_USAGE_DISTRIBUTION=partner ur_init >/dev/null; [ "$(cat "$UR_STATE/switch")" = off ]
}
@test "a switch file that holds anything but on reads as off" {
  mkdir -p "$UR_STATE"; echo maybe > "$UR_STATE/switch"; [ "$(ur_switch)" = off ]
  ur_init >/dev/null; [ "$(ur_switch)" = off ]
  E2B_USAGE_REPORT=on ur_init >/dev/null; [ "$(ur_switch)" = off ]
}
@test "the script version is three numbers with dots" {
  [[ "$UR_VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]
}
@test "no switch file reads as off" {
  [ "$(ur_switch)" = off ]
}
@test "the on command starts the first hour again" {
  ur_init >/dev/null; ur_set off >/dev/null; ur_write first-hour "a 1"; ur_set on >/dev/null
  [ ! -e "$UR_STATE/first-hour" ]
}
@test "a first verdict of on starts the first hour again" {
  echo x > "$UR_SDK_ENV"; ur_write next-due 1; ur_write first-hour "$BOOT 0"; UP=3600     # a schedule left behind, each file due at once
  ur_init >/dev/null; [ "$(ur_switch)" = on ]
  run ur_due; [ "$status" -ne 0 ]
}
@test "a start-time setting that is neither empty nor on is an off" {
  ur_init >/dev/null; E2B_USAGE_REPORT=false ur_init >/dev/null
  [ "$(cat "$UR_STATE/switch")" = off ]
}
@test "an off that cannot be recorded still turns the install off" {
  ur_init >/dev/null; [ "$(ur_switch)" = on ]
  mv() { return 1; }
  E2B_USAGE_REPORT=off ur_init >/dev/null; [ "$(ur_switch)" = off ]; [ -e "$UR_STATE/switch" ]
  unset -f mv
  rm -rf "$UR_STATE"; ur_init >/dev/null; [ "$(ur_switch)" = on ]
  mv() { return 1; }
  run ur_set off
  unset -f mv
  [ "$status" -eq 1 ]; [ "$(ur_switch)" = off ]; [ -e "$UR_STATE/switch" ]
  run ls "$UR_STATE"; [[ "$output" != *switch.* ]]
}
@test "a start-time off that cannot be written on an install with no switch is not forgotten" {
  echo x > "$UR_SDK_ENV"; mv() { return 1; }
  E2B_USAGE_REPORT=off ur_init >/dev/null; [ -e "$UR_STATE/switch" ]; [ "$(ur_switch)" = off ]
  unset -f mv
  ur_init >/dev/null; [ "$(ur_switch)" = off ]
  E2B_USAGE_REPORT=on ur_init >/dev/null; [ "$(ur_switch)" = off ]
}
@test "a start-time off with a state folder that cannot be made says so, prints no shell error and returns 0" {
  echo x > "$UR_SDK_ENV"; echo x > "$BATS_TEST_TMPDIR/file"; UR_STATE="$BATS_TEST_TMPDIR/file/state"     # no folder can be made under a file
  E2B_USAGE_REPORT=off run ur_init
  [ "$status" -eq 0 ]; [[ "$output" != *"usage-report.sh: line "* ]]     # the shell's own error for a failed redirection names the script and a line
  [[ "$output" == *"usage-report: off could not be recorded: this install is off only while E2B_USAGE_REPORT says so"* ]]
}
@test "as a process: init, off, on and a wrong word" {
  run env -u UR_NO_MAIN bash compose/scripts/usage-report.sh init
  [ "$status" -eq 0 ]; [ "$(cat "$UR_STATE/switch")" = on ]
  run env -u UR_NO_MAIN bash compose/scripts/usage-report.sh off
  [ "$status" -eq 0 ]; [ "$(cat "$UR_STATE/switch")" = off ]
  run env -u UR_NO_MAIN bash compose/scripts/usage-report.sh on
  [ "$status" -eq 0 ]; [ "$(cat "$UR_STATE/switch")" = on ]
  run env -u UR_NO_MAIN bash compose/scripts/usage-report.sh maybe
  [ "$status" -eq 2 ]
  run env -u UR_NO_MAIN bash -c 'bash compose/scripts/usage-report.sh init >&-'
  [ "$status" -eq 0 ]
}
@test "the ID and the secret are made together, in lowercase hex, mode 600" {
  ur_identity
  [[ "$UR_INSTALL_ID" =~ ^[0-9a-f]{32}$ ]]; [[ "$UR_SECRET" =~ ^[0-9a-f]{64}$ ]]
  [[ "$(ls -l "$UR_STATE/identity")" == -rw-------* ]]
  first="$UR_INSTALL_ID $UR_SECRET"; ur_identity; [ "$first" = "$UR_INSTALL_ID $UR_SECRET" ]
}
@test "a damaged identity file replaces both values, never one" {
  ur_identity; old_id="$UR_INSTALL_ID"; old_secret="$UR_SECRET"
  printf 'install_id=%s\nsecret=short\n' "$old_id" > "$UR_STATE/identity"; ur_identity
  [ "$old_id" != "$UR_INSTALL_ID" ]; [ "$old_secret" != "$UR_SECRET" ]
}
@test "both values from the environment win, one alone is ignored" {
  id="$(printf 'a%.0s' {1..32})"; secret="$(printf 'b%.0s' {1..64})"
  E2B_USAGE_INSTALL_ID="$id" E2B_USAGE_SECRET="$secret" ur_identity
  [ "$UR_INSTALL_ID" = "$id" ]; [ "$UR_SECRET" = "$secret" ]; [ ! -e "$UR_STATE/identity" ]
  E2B_USAGE_INSTALL_ID="$id" ur_identity; [ "$UR_INSTALL_ID" != "$id" ]
}
@test "an identity that can be neither read nor written fails and sets neither value" {
  ur_write() { return 1; }
  run ur_identity
  [ "$status" -ne 0 ]
  ur_identity || true; [ -z "${UR_INSTALL_ID:-}" ]; [ -z "${UR_SECRET:-}" ]
}
@test "the environment wins over the identity file, and only when both values are well formed" {
  ur_identity; on_file="$UR_INSTALL_ID $UR_SECRET"
  id="$(printf 'a%.0s' {1..32})"; secret="$(printf 'b%.0s' {1..64})"
  E2B_USAGE_INSTALL_ID="$id" E2B_USAGE_SECRET="$secret" ur_identity; [ "$UR_INSTALL_ID $UR_SECRET" = "$id $secret" ]
  E2B_USAGE_INSTALL_ID="$id" E2B_USAGE_SECRET="${secret^^}" ur_identity; [ "$UR_INSTALL_ID $UR_SECRET" = "$on_file" ]
  E2B_USAGE_INSTALL_ID="${id%a}" E2B_USAGE_SECRET="$secret" ur_identity; [ "$UR_INSTALL_ID $UR_SECRET" = "$on_file" ]
}
@test "a damaged ID replaces the secret too" {
  ur_identity; old_secret="$UR_SECRET"
  printf 'install_id=short\nsecret=%s\n' "$old_secret" > "$UR_STATE/identity"; ur_identity
  [ "$old_secret" != "$UR_SECRET" ]
}
@test "nothing is due in the first hour, counted on the boot clock" {
  ur_init >/dev/null; run ur_due; [ "$status" -ne 0 ]
  UP=$((UP + 3599)); run ur_due; [ "$status" -ne 0 ]
  UP=$((UP + 1)); run ur_due; [ "$status" -eq 0 ]
}
@test "a wall clock set forward does not shorten the first hour" {
  ur_init >/dev/null; ur_due || true
  NOW=$((NOW + 864000)); UP=$((UP + 60)); run ur_due; [ "$status" -ne 0 ]
}
@test "a reboot starts the hour again" {
  ur_init >/dev/null; ur_due || true
  BOOT=b; UP=3600; run ur_due; [ "$status" -ne 0 ]
  UP=7200; run ur_due; [ "$status" -eq 0 ]
}
@test "the stamp is the due time: 24 hours plus under 10 minutes" {
  ur_init >/dev/null; ur_stamp; due="$(cat "$UR_STATE/next-due")"
  [ "$due" -ge $((NOW + 86400)) ]; [ "$due" -lt $((NOW + 87000)) ]
  run ur_due; [ "$status" -ne 0 ]
  NOW="$due"; run ur_due; [ "$status" -eq 0 ]
}
@test "a stamp more than one period ahead counts as due" {
  ur_init >/dev/null; ur_write next-due $((NOW + 87001)); run ur_due; [ "$status" -eq 0 ]
}
@test "the script never sleeps" {
  run grep -nE '(^|[^a-z_-])sleep( |$)' compose/scripts/usage-report.sh
  [ "$status" -eq 1 ]
}
@test "a new install's first report carries the current day, marked partial" {
  ur_init >/dev/null; [ "$(ur_days 1)" = "2026-12-02 true" ]
}
@test "later reports carry complete days not yet delivered, at most 6 back, oldest first" {
  ur_init >/dev/null; ur_write on-since 0; echo 2026-11-30 > "$UR_STATE/delivered"
  [ "$(ur_days 0 | tr '\n' ' ')" = "2026-11-26 false 2026-11-27 false 2026-11-28 false 2026-11-29 false 2026-12-01 false " ]
}
@test "no day that began before the switch-on is carried" {
  echo x > "$UR_SDK_ENV"; ur_init >/dev/null     # switched on at noon, 2 December
  [ -z "$(ur_days 1)" ]
  NOW=$((NOW + 2 * 86400)); [ "$(ur_days 0)" = "2026-12-03 false" ]
}
@test "a missing or damaged on-since carries no day and is set to now" {
  ur_init >/dev/null; rm "$UR_STATE/on-since"
  [ -z "$(ur_days 0)" ]; [ "$(cat "$UR_STATE/on-since")" = "$NOW" ]
  echo soon > "$UR_STATE/on-since"
  [ -z "$(ur_days 1)" ]; [ "$(cat "$UR_STATE/on-since")" = "$NOW" ]
}
@test "an on-since later than the clock carries no day and is left as it is" {
  ur_init >/dev/null; ur_write on-since $((NOW + 604800))     # written while the clock was a week ahead
  [ -z "$(ur_days 1)" ]; [ "$(cat "$UR_STATE/on-since")" = "$((NOW + 604800))" ]
  NOW=$((NOW + 777600)); [ "$(ur_days 0)" = "2026-12-10 false" ]     # nine days on: the first day that starts after it
}
@test "a clock that runs behind for a while brings back no day from before the switch-on" {
  echo x > "$UR_SDK_ENV"; ur_init >/dev/null     # switched on at noon, 2 December
  on="$NOW"; NOW=$((NOW - 400 * 86400)); [ -z "$(ur_days 0)" ]
  NOW=$((on + 86400)); [ -z "$(ur_days 0)" ]; [ "$(cat "$UR_STATE/on-since")" = "$on" ]
}
@test "a day's entry is the three queries' numbers" {
  [ "[$(ur_day_json 2026-12-02 false)]" = "$DAYS" ]
}
@test "a day with no rows is zeros" {
  printf '0\t0\n' > "$CH/events"; printf '0\n' > "$CH/peak"; printf '0\t0\t0\n' > "$CH/hours"
  [[ "$(ur_day_json 2026-12-01 false)" == *'"creates":0,"resumes":0,"peak_running":0,"teams":0,"vcpu_hours":0,"memory_gib_hours":0}' ]]
}
@test "a day whose query fails or returns a null is left out whole" {
  rm "$CH/peak"; run ur_day_json 2026-12-01 false; [ "$status" -ne 0 ]; [ -z "$output" ]
  printf '\\N\n' > "$CH/peak"; run ur_day_json 2026-12-01 false; [ "$status" -ne 0 ]; [ -z "$output" ]
}
@test "every query names its UTC bounds and its three limits, and a start sorts before an end" {
  ur_day_json 2026-12-02 false >/dev/null
  [ "$(grep -c "timestamp >= toDateTime64('2026-12-02 00:00:00', 9, 'UTC')" "$CH/sql")" -eq 3 ]
  [ "$(grep -c "timestamp < toDateTime64('2026-12-03 00:00:00', 9, 'UTC')" "$CH/sql")" -eq 3 ]
  [ "$(grep -c 'SETTINGS max_execution_time = 3, max_threads = 2, max_memory_usage = 268435456' "$CH/sql")" -eq 3 ]
  grep -q 'ORDER BY t ASC, delta DESC' "$CH/sql"
  [ "$(grep -c -- '^-q --noproxy 127.0.0.1 ' "$CURL_LOG")" -eq 3 ]
}
@test "nothing is due while the switch is off, or while a stop mark names this type and version" {
  ur_init >/dev/null; ur_write next-due "$NOW"; run ur_due; [ "$status" -eq 0 ]
  ur_write stopped "$UR_TYPE $UR_VERSION"; run ur_due; [ "$status" -ne 0 ]
  ur_write stopped "$UR_TYPE 0.0.0"; run ur_due; [ "$status" -eq 0 ]
  ur_set off >/dev/null; run ur_due; [ "$status" -ne 0 ]
}
@test "a stamp that cannot be written fails" {
  ur_init >/dev/null; mv() { return 1; }
  run ur_stamp; [ "$status" -ne 0 ]
}
@test "a next-due that holds no number counts as due and prints nothing" {
  ur_init >/dev/null; true > "$UR_STATE/next-due"; run ur_due; [ "$status" -eq 0 ]; [ -z "$output" ]
}
@test "a reboot starts the hour again, also once the earlier hour has ended" {
  ur_init >/dev/null; ur_due || true
  BOOT=b; UP=3700; run ur_due; [ "$status" -ne 0 ]
}
@test "a new install's first day is carried again once it is complete" {
  ur_init >/dev/null; NOW=$((NOW + 86400)); [ "$(ur_days 0)" = "2026-12-02 false" ]
}
@test "a day with any value that is not a plain number is left out whole" {
  for bad in '\\N\t37' '412\t\\N' 'nan\t37' '-1\t37' '01\t37' '412\t\t37' '412\t37\nERROR'; do
    printf '%b\n' "$bad" > "$CH/events"; run ur_day_json 2026-12-02 false; [ "$status" -ne 0 ]; [ -z "$output" ]
  done
  printf '412\t37\n' > "$CH/events"
  for bad in '\\N\t1830.5\t3661' '3\t\\N\t3661' '3\t1830.5\t\\N' '3\t1e21\t3661'; do
    printf '%b\n' "$bad" > "$CH/hours"; run ur_day_json 2026-12-02 false; [ "$status" -ne 0 ]; [ -z "$output" ]
  done
}
@test "the day after the last day of a year is the first day of the next" {
  ur_day_json 2026-12-31 false >/dev/null
  [ "$(grep -c "timestamp < toDateTime64('2027-01-01 00:00:00', 9, 'UTC')" "$CH/sql")" -eq 3 ]
}
DAYS='[{"day":"2026-12-02","partial":false,"creates":412,"resumes":37,"peak_running":96,"teams":3,"vcpu_hours":1830.5,"memory_gib_hours":3661}]'
fixed() { UR_INSTALL_ID=9f1c2a7e4b6d4c0e8a51d3f2b7c9e604 UR_ARCH=amd64 UR_CORES=33-64 UR_MEMORY_GIB=257-512 UR_HUGEPAGES_GIB=400 UR_CLOUD=aws; }
doc() { ur_document 3f6c1d0a9b2e4c718a5d7e9f0b1c2d3e "$1"; }
recorded() {   # recorded <suffix> <document>
  local f="tests/fixtures/usage-report/$UR_VERSION$1.json"
  [ -n "$2" ] || return 1     # an empty document is never a match, and is never recorded
  if [ ! -e "$f" ] && [ -n "${UR_RECORD:-}" ]; then printf '%s\n' "$2" > "$f"; fi
  [ "$2" = "$(cat "$f")" ]
}
@test "the document is this version's recorded report" {
  fixed; export E2B_USAGE_ORG_DOMAIN=example.com MAX_SANDBOXES_PER_NODE=200
  recorded "" "$(doc "$DAYS")"
}
@test "each optional field left out matches its recorded copy" {
  fixed; export MAX_SANDBOXES_PER_NODE=200
  recorded .no-org-domain "$(doc "$DAYS")"
  unset MAX_SANDBOXES_PER_NODE; export E2B_USAGE_ORG_DOMAIN=example.com
  recorded .no-limits "$(doc "$DAYS")"
  export MAX_SANDBOXES_PER_NODE=200; recorded .no-days "$(doc '[]')"
}
@test "an 18-digit sandbox limit is printed unchanged" {
  fixed; export MAX_SANDBOXES_PER_NODE=999999999999999999
  [[ "$(doc '[]')" == *'"limits":{"max_sandboxes":999999999999999999}'* ]]
}
@test "cores and memory go out as bands" {
  [ "$(ur_band cores 8) $(ur_band cores 9) $(ur_band cores 64) $(ur_band cores 129)" = "1-8 9-16 33-64 129+" ]
  [ "$(ur_band memory 16) $(ur_band memory 17) $(ur_band memory 512) $(ur_band memory 513)" = "1-16 17-32 257-512 513+" ]
  ur_machine; [ "$UR_CORES" = 33-64 ]; [ "$UR_MEMORY_GIB" = 257-512 ]; [ "$UR_HUGEPAGES_GIB" = 400 ]
}
@test "cloud is the start-time value, else read from DMI, else unknown, never the raw string" {
  E2B_USAGE_CLOUD=gcp ur_machine; [ "$UR_CLOUD" = gcp ]
  E2B_USAGE_CLOUD='My Cloud' ur_machine; [ "$UR_CLOUD" = unknown ]
  mkdir -p "$UR_DMI"; echo 'Some Vendor Inc.' > "$UR_DMI/sys_vendor"; ur_machine; [ "$UR_CLOUD" = other ]
}
@test "a known firmware string names the cloud, and the start-time value still wins" {
  mkdir -p "$UR_DMI"
  echo 'Amazon EC2' > "$UR_DMI/sys_vendor"; echo 'c6g.metal' > "$UR_DMI/product_name"; ur_machine; [ "$UR_CLOUD" = aws ]
  echo 'Google' > "$UR_DMI/sys_vendor"; echo 'Google Compute Engine' > "$UR_DMI/product_name"; ur_machine; [ "$UR_CLOUD" = gcp ]
  E2B_USAGE_CLOUD=azure ur_machine; [ "$UR_CLOUD" = azure ]
  echo 'Google Compute Engine, almost' > "$UR_DMI/product_name"; ur_machine; [ "$UR_CLOUD" = other ]
  rm "$UR_DMI/product_name"; ur_machine; [ "$UR_CLOUD" = other ]
  echo ' Amazon EC2' > "$UR_DMI/sys_vendor"; ur_machine; [ "$UR_CLOUD" = other ]
  echo 'Microsoft Corporation' > "$UR_DMI/sys_vendor"; echo 'Virtual Machine' > "$UR_DMI/product_name"; echo 1234-5678-9012-3456-7890-1234-56 > "$UR_DMI/chassis_asset_tag"; ur_machine; [ "$UR_CLOUD" = other ]     # the tag decides: Azure's vendor and product name with another tag are not Azure
  tag=7783-7084-3265-9085-8269-3286-77; echo "$tag" > "$UR_DMI/chassis_asset_tag"; ur_machine; [ "$UR_CLOUD" = azure ]
  E2B_USAGE_CLOUD=gcp ur_machine; [ "$UR_CLOUD" = gcp ]
  echo "$tag, almost" > "$UR_DMI/chassis_asset_tag"; ur_machine; [ "$UR_CLOUD" = other ]
  echo " $tag" > "$UR_DMI/chassis_asset_tag"; ur_machine; [ "$UR_CLOUD" = other ]
}
@test "a firmware entry that is no readable file gives unknown or other, and prints nothing" {
  mkdir -p "$UR_DMI/sys_vendor"
  run ur_machine; [ "$status" -eq 0 ]; [ -z "$output" ]
  ur_machine; [ "$UR_CLOUD" = unknown ]
  rmdir "$UR_DMI/sys_vendor"; echo 'Some Vendor Inc.' > "$UR_DMI/sys_vendor"; mkdir "$UR_DMI/product_name"
  run ur_machine; [ "$status" -eq 0 ]; [ -z "$output" ]
  ur_machine; [ "$UR_CLOUD" = other ]
  mkdir "$UR_DMI/chassis_asset_tag"
  run ur_machine; [ "$status" -eq 0 ]; [ -z "$output" ]
}
first_report() { ur_init >/dev/null; ur_due || true; UP=$((UP + 3600)); }
@test "one POST, with exactly these flags" {
  first_report; ur_run >/dev/null
  post="$(grep -v '127.0.0.1:8123' "$CURL_LOG" | grep -v '^stamped$')"
  [ "$(printf '%s\n' "$post" | wc -l)" -eq 1 ]
  [[ "$post" == "-q --silent "* ]]
  [[ "$post" == *"--max-time 10 --request POST"* ]]
  [[ "$post" == *"--header Content-Type: application/json"* ]]
  [[ "$post" =~ --header\ Authorization:\ Bearer\ [0-9a-f]{64}\  ]]
  [[ "$post" == *"--user-agent e2b-embed-usage-report/1.0.0"* ]]
  [[ "$post" == *"--output /dev/null --write-out %{http_code} https://telemetry.e2b.dev/v1/events" ]]
  [[ "$post" != *"--location"* ]]; [[ "$post" != *" -L"* ]]; [[ "$post" != *"--retry"* ]]
  jq -e '.type == "dev.e2b.embed.usage_report" and (.id | test("^[0-9a-f]{32}$")) and .data.days[0].partial == true' "$BODY"
}
@test "the stamp is written before the POST, and nothing is sent when it cannot be written" {
  first_report; ur_run >/dev/null; grep -q '^stamped$' "$CURL_LOG"
  rm -f "$CURL_LOG" "$UR_STATE/next-due"; ur_stamp() { return 1; }
  run ur_run; [ "$status" -eq 0 ]; [ ! -e "$CURL_LOG" ]
}
@test "a 2xx marks the complete days delivered, never the partial one" {
  first_report; ur_write on-since 0; ur_run >/dev/null
  [ "$(jq '.data.days | length' "$BODY")" -eq 7 ]
  [ "$(wc -l < "$UR_STATE/delivered")" -eq 6 ]; [ "$(sort "$UR_STATE/delivered" | head -1)" = 2026-11-26 ]
  run grep -c 2026-12-02 "$UR_STATE/delivered"; [ "$output" = 0 ]
}
@test "collecting stops after 30 seconds, and the report still leaves" {
  first_report; ur_write on-since 0; SECONDS=31; ur_run >/dev/null
  [ "$(jq '.data.days | length' "$BODY")" -eq 0 ]
}
@test "a day that fails is skipped and the others are sent" {
  first_report; ur_write on-since 0
  ur_day_json() { [ "$1" != 2026-11-28 ] || return 1; printf '{"day":"%s","partial":%s}' "$1" "$2"; }
  ur_run >/dev/null
  [ "$(jq '.data.days | length' "$BODY")" -eq 6 ]
  [ "$(jq '[.data.days[].day] | index("2026-11-28")' "$BODY")" = null ]
  run grep -c 2026-11-28 "$UR_STATE/delivered"; [ "$output" = 0 ]
}
# shellcheck disable=SC2143  # the form it asks for, a command negated with !, cannot fail a bats test, so this test compares grep's output with -z
@test "an off written while a pass is under way stops that report" {
  first_report; ur_machine() { fixed; ur_write switch off; }
  run ur_run; [ "$status" -eq 0 ]
  [ -s "$UR_STATE/next-due" ]; [ -z "$(grep -v '127.0.0.1:8123' "$CURL_LOG")" ]
}
@test "a 410 stops this type until the on command or a later script version" {
  first_report; export STATUS=410; ur_run >/dev/null
  [ "$(cat "$UR_STATE/stopped")" = "dev.e2b.embed.usage_report 1.0.0" ]; [ "$(ur_switch)" = on ]
  NOW=$((NOW + 90000)); run ur_due; [ "$status" -ne 0 ]
  UR_VERSION=1.0.1; run ur_due; [ "$status" -eq 0 ]
  UR_VERSION=1.0.0; ur_set on >/dev/null; [ ! -e "$UR_STATE/stopped" ]
}
@test "any other answer leaves the days for the next report" {
  first_report; ur_write on-since 0
  for s in 000 301 400 429 503; do export STATUS="$s"; rm -f "$UR_STATE/next-due"; ur_run >/dev/null; done
  [ ! -s "$UR_STATE/delivered" ]; [ ! -e "$UR_STATE/stopped" ]
}
@test "the secret is in no line the script prints" {
  first_report; out="$(ur_run 2>&1; ur_notice 2>&1)"; ur_identity
  [[ "$out" == *'usage-report: sending {"specversion":"1.0"'* ]]; [[ "$out" != *"$UR_SECRET"* ]]
}
@test "the notice shows the document, the host, when, and the off command of the shape" {
  ur_init >/dev/null
  E2B_USAGE_SHAPE=kubernetes run ur_notice
  [[ "$output" == *"kubectl -n e2b exec e2b-0 -c ready -- bash /opt/e2b/scripts/usage-report.sh off"* ]]
  [[ "$output" == *'"type": "dev.e2b.embed.usage_report"'* ]]; [[ "$output" == *"https://telemetry.e2b.dev/v1/events"* ]]
  [[ "$output" == *"no sooner than one hour after the report was turned on"* ]]
  [[ "$output" == *'"day": "2026-12-02"'* ]]     # a new install sends its first day, so the document holds it
  ur_stamp; run ur_notice
  [[ "$output" == *"The next one leaves at 2026-12-03 12:0"* ]]; [[ "$output" != *"no sooner than one hour"* ]]
}
@test "the notice says stopped, not ON, when E2B stopped this script version" {
  ur_init >/dev/null; ur_write stopped "$UR_TYPE $UR_VERSION"; run ur_notice
  [[ "$output" == *"usage-report: STOPPED by E2B"* ]]; [[ "$output" != *"usage-report: ON."* ]]
}
@test "as a process with a pod's environment, a POST that gets no answer ends well" {
  printf '#!/bin/sh\necho 48\n' > "$BATS_TEST_TMPDIR/stub/nproc"; chmod +x "$BATS_TEST_TMPDIR/stub/nproc"
  mkdir -p "$UR_PROC/sys/kernel/random"; echo a > "$UR_PROC/sys/kernel/random/boot_id"; echo 100.00 > "$UR_PROC/uptime"
  as_pod() { env -u UR_NO_MAIN -u E2B_USAGE_CLOUD -u E2B_USAGE_INSTALL_ID -u E2B_USAGE_SECRET E2B_USAGE_SHAPE=kubernetes STATUS=000 bash compose/scripts/usage-report.sh "$@"; }
  run as_pod init; [ "$status" -eq 0 ]; [[ "$output" != *"unbound variable"* ]]
  run as_pod run; [ "$status" -eq 0 ]
  echo 3700.00 > "$UR_PROC/uptime"
  run as_pod run; [ "$status" -eq 0 ]
  [[ "$output" != *"unbound variable"* ]]; [[ "$output" == *"usage-report: answered 000"* ]]
}
@test "as a process, init prints the off command whatever else fails" {
  printf '#!/bin/sh\nexit 1\n' > "$BATS_TEST_TMPDIR/stub/jq"; chmod +x "$BATS_TEST_TMPDIR/stub/jq"
  run env -u UR_NO_MAIN bash compose/scripts/usage-report.sh init
  [ "$status" -eq 0 ]; [[ "$output" == *"usage-report.sh off"* ]]
  echo soon > "$UR_STATE/next-due"
  run env -u UR_NO_MAIN bash compose/scripts/usage-report.sh init
  [ "$status" -eq 0 ]; [[ "$output" == *"usage-report.sh off"* ]]
}
@test "delivered keeps no day older than 7 days" {
  first_report; ur_write on-since 0; echo 2026-11-20 > "$UR_STATE/delivered"; ur_run >/dev/null
  run grep -c 2026-11-20 "$UR_STATE/delivered"; [ "$output" = 0 ]
}
@test "the guide's field list is the document's field list" {
  doc_fields="$(jq -r '[.data | paths(type != "object" and type != "array") | map(if type == "number" then "[]" else . end) | join(".") | gsub("\\.\\[\\]"; "[]")] | unique[]' "tests/fixtures/usage-report/$UR_VERSION.json")"
  # shellcheck disable=SC2016  # the backticks are Markdown's, matched literally
  guide_fields="$(sed -n '/^### Usage report$/,/^## /p' docs/REFERENCE.md | sed -n '/^| Field | Example | Meaning |$/,/^$/p' | sed -n 's/^| `\([^`]*\)` |.*/\1/p' | LC_ALL=C sort -u)"
  [ -n "$guide_fields" ]; [ "$doc_fields" = "$guide_fields" ]
}
@test "a stamp that is not there after its write fails" {
  ur_init >/dev/null; mv() { :; }     # reports success and moves nothing
  run ur_stamp; [ "$status" -ne 0 ]
}
@test "a boot clock that cannot be read makes nothing due, prints nothing and writes nothing" {
  ur_init >/dev/null; ur_write first-hour "a 100"
  ur_boot_clock() { echo "cannot read" >&2; return 1; }
  run ur_due; [ "$status" -ne 0 ]; [ -z "$output" ]; [ "$(cat "$UR_STATE/first-hour")" = "a 100" ]
}
@test "a sandbox limit that is not 1 to 18 digits is left out, and its leading zeros are dropped" {
  fixed; export E2B_USAGE_ORG_DOMAIN=example.com
  for bad in 0 abc -5 1000000000000000000 '{"a":1}'; do
    export MAX_SANDBOXES_PER_NODE="$bad"; recorded .no-limits "$(doc "$DAYS")"
  done
  export MAX_SANDBOXES_PER_NODE=0200; recorded "" "$(doc "$DAYS")"
}
@test "the processor type is amd64, arm64 or other, never the machine's own word" {
  uname() { echo x86_64; }; ur_machine; [ "$UR_ARCH" = amd64 ]
  uname() { echo aarch64; }; ur_machine; [ "$UR_ARCH" = arm64 ]
  uname() { echo riscv64; }; ur_machine; [ "$UR_ARCH" = other ]
}
@test "memory is rounded up to a whole GiB, and the hugepage pool counts the page size" {
  printf 'MemTotal: 16777217 kB\nHugePages_Total: 400\nHugepagesize: 1048576 kB\n' > "$UR_PROC/meminfo"
  ur_machine; [ "$UR_MEMORY_GIB" = 17-32 ]; [ "$UR_HUGEPAGES_GIB" = 400 ]
}
@test "an image named without a tag sends no build, never a registry's name" {
  fixed; export E2B_USAGE_BUILD_IMAGE=registry.example.com:5000/mirror/tools E2B_USAGE_API_IMAGE=registry.example.com/mirror/api
  [ "$(doc '[]' | jq -c '[.data.embed.build, .data.embed.api]')" = '["",""]' ]
  export E2B_USAGE_BUILD_IMAGE=tools E2B_USAGE_API_IMAGE=localhost
  [ "$(doc '[]' | jq -c '[.data.embed.build, .data.embed.api]')" = '["",""]' ]
  # shellcheck disable=SC2155  # printf only repeats a letter: there is no failure for export to hide
  export E2B_USAGE_BUILD_IMAGE="r/tools@sha256:$(printf 'a%.0s' {1..64})" E2B_USAGE_API_IMAGE="r/api:v2@sha256:$(printf 'b%.0s' {1..64})"
  [ "$(doc '[]' | jq -c '[.data.embed.build, .data.embed.api]')" = '["","v2"]' ]
}
@test "init prints the notice at every start of an install that is on" {
  ur_init >/dev/null; [[ "$(ur_init)" == "$(ur_notice | sed -n 1,4p)"* ]]
}
@test "the document in the log is the body that is sent" {
  first_report; out="$(ur_run)"
  [ "$(printf '%s\n' "$out" | sed -n 's/^usage-report: sending //p')" = "$(cat "$BODY")" ]
}
@test "any 2xx adds to the delivered days and keeps the ones already there" {
  first_report; ur_write on-since 0; echo 2026-11-30 > "$UR_STATE/delivered"; export STATUS=200; ur_run >/dev/null
  [ "$(grep -c 2026-11-30 "$UR_STATE/delivered")" -eq 1 ]; [ "$(wc -l < "$UR_STATE/delivered")" -eq 6 ]
}
@test "the report of the next day carries no unfinished day" {
  first_report; ur_run >/dev/null; NOW="$(cat "$UR_STATE/next-due")"; ur_run >/dev/null
  [ "$(jq -c '[.data.days[] | [.day, .partial]]' "$BODY")" = '[["2026-12-02",false]]' ]
}
@test "a directory in place of a state file makes the write fail and leaves nothing inside it" {
  mkdir -p "$UR_STATE/identity"
  run ur_identity; [ "$status" -ne 0 ]
  run ls "$UR_STATE/identity"; [ -z "$output" ]
}
@test "a first-hour that holds no number starts the hour again and prints nothing" {
  ur_init >/dev/null; ur_write first-hour "a soon"
  run ur_due; [ "$status" -ne 0 ]; [ -z "$output" ]; [ "$(cat "$UR_STATE/first-hour")" = "a 100" ]
}
@test "a memory file value that is no plain number counts as zero and runs nothing" {
  # shellcheck disable=SC2016  # the text must reach the script unexpanded
  printf 'MemTotal: 528000000 kB\nHugePages_Total: x[$(>%s/ran)]\nHugepagesize: 2048 kB\n' "$BATS_TEST_TMPDIR" > "$UR_PROC/meminfo"
  # shellcheck disable=SC2218  # this calls the script's function: the stub that the next test defines exists only in that test's shell
  ur_machine; [ "$UR_HUGEPAGES_GIB" = 0 ]; [ ! -e "$BATS_TEST_TMPDIR/ran" ]
}
@test "an off and an on given while a pass is under way stop that report too" {
  first_report; ur_machine() { fixed; ur_set off >/dev/null; ur_set on >/dev/null; }
  run ur_run; [ "$status" -eq 0 ]
  run grep -v '127.0.0.1:8123' "$CURL_LOG"; [ -z "$output" ]
}
@test "ready checks for an earlier install before its loop and reports inside it" {
  script="$(docker compose --project-directory compose config --format json | jq -r '.services.ready.command[2]' | sed 's/\$\$/$/g')"
  n() { printf '%s\n' "$script" | grep -n -m1 -F "$1" | cut -d: -f1; }
  [ "$(n 'usage-report.sh init')" -lt "$(n 'while :; do')" ]
  [ "$(n 'usage-report.sh init')" -lt "$(n '> /run/e2b/sdk.env')" ]     # init tells a new install from an earlier one by this file
  [ "$(n '> /run/e2b/sdk.env')" -lt "$(n 'usage-report.sh run')" ]
  [ "$(n 'usage-report.sh run')" -lt "$(n 'sleep 5')" ]
  printf '%s\n' "$script" | grep -qxE ' *timeout 20 /bin/bash /opt/e2b/scripts/usage-report.sh init \|\| true'
  printf '%s\n' "$script" | grep -qxE ' *timeout 60 /bin/bash /opt/e2b/scripts/usage-report.sh run \|\| true'
}
@test "no guide says that nothing leaves the node" {
  run grep -n 'Nothing leaves the node' README.md compose/README.md kubernetes/README.md terraform/*/README.md docs/*.md
  [ "$status" -eq 1 ]
}
