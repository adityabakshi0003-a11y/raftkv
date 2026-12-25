#!/usr/bin/env bash
# Consistency gate for the human-facing documentation: required README
# sections, non-trivial docs/ files, and CI badge URLs that point at this
# repository. Used by the CI "docs-lint" job.
#
# Usage: scripts/check-docs.sh

set -euo pipefail

REPO_URL="https://github.com/adityabakshi0003-a11y/raftkv"
CI_BADGE_URL="${REPO_URL}/actions/workflows/ci.yml/badge.svg"

problems=()

fail_later() {
  problems+=("$1")
}

# --- README ---------------------------------------------------------------

README_MISSING=""
if [ ! -f README.md ]; then
  fail_later 'README.md is missing'
  README_MISSING=1
fi

if [ -z "${README_MISSING}" ]; then
  check_section() {
    local pattern="$1"
    local label="$2"
    if ! grep -qE "^## ${pattern}" README.md; then
      fail_later "README.md: missing or misplaced '## ${label}' section"
    fi
  }

  check_section 'Features' 'Features'
  check_section 'Quickstart' 'Quickstart'
  check_section '(HTTP )?API' 'API'
  check_section 'Architecture' 'Architecture'
  check_section 'Testing( & CI)?' 'Testing/CI'
  check_section 'License' 'License'

  # Every CI badge (*.svg hosted on github.com) must point at THIS
  # repository's workflow, not at some other project's status page.
  badge_urls="$(grep -oE 'https://[^)"[:space:]]*badge\.svg' README.md | sort -u || true)"
  if [ -z "${badge_urls}" ]; then
    fail_later "README.md: no CI badge found (expected ${CI_BADGE_URL})"
  fi
  while IFS= read -r url; do
    if [ -z "${url}" ]; then
      continue
    fi
    if [ "${url}" != "${CI_BADGE_URL}" ]; then
      fail_later "README.md: CI badge URL does not point at this repository: ${url}"
    fi
  done <<< "${badge_urls}"
fi

# --- docs/ ----------------------------------------------------------------

for doc in docs/ARCHITECTURE.md docs/SPEC.md; do
  if [ ! -s "${doc}" ]; then
    fail_later "${doc} is missing or empty"
  fi
done

if [ -s docs/SPEC.md ]; then
  spec_lines="$(wc -l < docs/SPEC.md)"
  if [ "${spec_lines}" -lt 100 ]; then
    fail_later "docs/SPEC.md has only ${spec_lines} lines; the binding contract should be > 100"
  fi
fi

if [ -s docs/ARCHITECTURE.md ]; then
  arch_lines="$(wc -l < docs/ARCHITECTURE.md)"
  if [ "${arch_lines}" -lt 100 ]; then
    fail_later "docs/ARCHITECTURE.md has only ${arch_lines} lines; expected a substantial document"
  fi
fi

# --- report ---------------------------------------------------------------

if [ "${#problems[@]}" -gt 0 ]; then
  echo 'documentation check FAILED:' >&2
  for problem in "${problems[@]}"; do
    printf '  - %s\n' "${problem}" >&2
  done
  exit 1
fi

echo 'documentation check passed.'
