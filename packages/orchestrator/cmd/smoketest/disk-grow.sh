#!/usr/bin/env bash
# Runs the disk growth tests that match DISK_GROW_RUN, all by default, for
# "make test-disk-grow". Each has a process of its own: files that a test has
# deleted stay mapped, and keep their space, until its process ends.
set -euo pipefail

# The caller's relative paths are not about the folder of the tests.
DISK_GROW_DATA=$(realpath "$DISK_GROW_DATA")
DISK_GROW_GUEST=$(realpath "$DISK_GROW_GUEST")
HOST_ENVD_PATH=$(realpath "$HOST_ENVD_PATH")
export DISK_GROW_DATA DISK_GROW_GUEST HOST_ENVD_PATH

cd "$(dirname "$0")"
tests="$DISK_GROW_GUEST/smoketest.test"
run="${DISK_GROW_RUN:-^TestDiskGrow}"
go test -tags diskgrow -c -o "$tests" .

if ! listed=$("$tests" -test.list "$run"); then
	echo "cannot list the tests that match '$run'" >&2
	exit 1
fi
names=$(grep '^TestDiskGrow' <<<"$listed" || true)
if [ -z "$names" ]; then
	echo "no disk growth test matches '$run'" >&2
	exit 1
fi

failed=0
for name in $names; do
	"$tests" -test.v -test.count=1 -test.parallel=4 -test.timeout=20m -test.run "^$name\$" || failed=1
done

exit "$failed"
