#!/bin/bash
# Whether something changed that the backend tests look at. GitHub asks this first (.github/workflows/pod.yml): the Rust
# tests always start, because a pull request waits forever for a required check that never comes.
#
#   deploy/pods/backend-changed.sh OLD NEW
#
# OLD and NEW are commits. It prints "changed=yes" or "changed=no", and yes when it can't tell.

set -eu -o pipefail
if [ $# != 2 ]; then
  echo "usage: deploy/pods/backend-changed.sh OLD NEW" >&2
  exit 2
fi
cd "$(dirname "$0")/../.."
backend=(crates migrations Cargo.toml Cargo.lock clippy.toml Dockerfile .dockerignore .env.example deploy/pods deploy/pod.yaml
  docs/openapi.json .github/workflows/pod.yml ':(exclude,glob)**/*.md')

if [ -z "$1" ]; then
  echo "Everything is tested here, whatever changed." >&2
  echo "changed=yes"
elif ! git cat-file -e "$1^{commit}" 2>/dev/null && ! git fetch --quiet --depth=1 origin "$1"; then
  echo "The commit from before is gone, so everything is tested." >&2
  echo "changed=yes"
else
  files=$(git diff --name-only --no-renames "$1" "$2" -- "${backend[@]}")
  if [ -n "$files" ]; then
    printf 'Changed in the backend:\n%s\n' "$files" >&2
    echo "changed=yes"
  else
    echo "Nothing in the backend changed, so there is nothing to test." >&2
    echo "changed=no"
  fi
fi
