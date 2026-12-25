#!/usr/bin/env bash
# Coverage gate: fail when the total coverage of ./internal/... drops below
# the threshold. Used by the CI "coverage" job (which pre-generates the
# profile under -race) and by `make coverage`.
#
# Usage: scripts/check-coverage.sh [profile]     (default: coverage.out)
# Env:   COVERAGE_MIN   minimum acceptable total percent (default 70)

set -euo pipefail

THRESHOLD="${COVERAGE_MIN:-70}"
PROFILE="${1:-coverage.out}"

# Resolve a relative profile path against the caller's directory before we
# change to the repository root below.
case "${PROFILE}" in
  /*) ;;
  *) PROFILE="${PWD}/${PROFILE}" ;;
esac

# The Go commands below assume the repository root.
cd "$(dirname "${BASH_SOURCE[0]}")/.."

# Generate the profile on demand so the script also works standalone.
if [ ! -f "${PROFILE}" ]; then
  echo "coverage profile ${PROFILE} not found; generating..."
  go test -coverprofile="${PROFILE}" ./internal/...
fi

# "go tool cover -func" ends its summary with e.g. "total: (statements) 78.4%".
# Grab the percentage and strip the trailing "%".
total="$(go tool cover -func="${PROFILE}" | awk '/^total:/ {print substr($3, 1, length($3)-1)}')"

if [ -z "${total}" ]; then
  echo "could not parse a total line from 'go tool cover -func=${PROFILE}'" >&2
  exit 1
fi

echo "total coverage: ${total}% (minimum: ${THRESHOLD}%)"

if awk -v got="${total}" -v min="${THRESHOLD}" 'BEGIN { exit (got + 0 >= min + 0) ? 0 : 1 }'; then
  echo 'PASS: coverage gate satisfied'
else
  echo "FAIL: total coverage ${total}% is below the ${THRESHOLD}% gate" >&2
  exit 1
fi
