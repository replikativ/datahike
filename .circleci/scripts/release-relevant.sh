#!/usr/bin/env bash
# Prints true when HEAD changes a path outside .circleci/release-skip-paths.
set -euo pipefail

root=$(git rev-parse --show-toplevel)
patterns=$(grep -Ev '^[[:space:]]*(#|$)' "$root/.circleci/release-skip-paths")
changed=$(git diff --name-only HEAD~1)

if [ -n "$changed" ] && grep -Evq -e "$patterns" <<<"$changed"; then
  echo true
else
  echo false
fi
