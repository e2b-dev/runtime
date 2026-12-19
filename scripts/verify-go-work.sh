#!/usr/bin/env bash
# Verify go.work covers every Go module under packages/.
#
# Root cause: packages/ is a multi-module workspace. When a new package is
# added without a `go work use` entry, local builds and the golangci lint job
# silently skip it (go.work takes precedence), so the package is only compiled
# once it reaches CI on a different machine - or never. Conversely, a `use`
# entry pointing at a deleted directory breaks `go work sync` for everyone.
#
# Matches the existing scripts/*.sh convention. No dependencies beyond coreutils.
#
#   ./scripts/verify-go-work.sh
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORK_FILE="$REPO/go.work"
PACKAGES="$REPO/packages"

if [[ ! -f "$WORK_FILE" ]]; then
  echo "go.work missing at $WORK_FILE" >&2
  exit 1
fi

# Modules actually present on disk (any directory containing go.mod).
actual=$(find "$PACKAGES" -name go.mod -not -path '*/node_modules/*' -printf '%h\n' 2>/dev/null \
  | sed "s#^$REPO/##" | sort -u)

# Modules listed in go.work (handles both `use (...)` blocks and `use x` lines).
listed=$(sed -n '/^use/,/^)/p' "$WORK_FILE" \
  | sed -E 's/^[[:space:]]*use[[:space:]]*\(?[[:space:]]*//; s/^[[:space:]]*\).*//; s/[[:space:]]*(\/\/.*)?$//; s/^\.\///' \
  | grep -Ev '^($|use|\))' | sort -u)

missing=$(comm -23 <(printf '%s\n' "$actual") <(printf '%s\n' "$listed") | grep -v '^$' || true)
stale=$(comm -13 <(printf '%s\n' "$actual") <(printf '%s\n' "$listed") | grep -v '^$' || true)

echo "Go workspace: $(printf '%s\n' "$actual" | grep -c . ) modules on disk, $(printf '%s\n' "$listed" | grep -c . ) listed in go.work"
status=0
if [[ -n "$missing" ]]; then
  echo "NOT in go.work (these packages are skipped by local builds/lint):" >&2
  printf '  - %s\n' $missing >&2
  status=1
fi
if [[ -n "$stale" ]]; then
  echo "IN go.work but no go.mod found (breaks 'go work sync'):" >&2
  printf '  - %s\n' $stale >&2
  status=1
fi
if [[ $status -eq 0 ]]; then echo "OK: go.work matches packages/."; fi
exit $status
