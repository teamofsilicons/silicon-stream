#!/bin/bash
# Shows the most important lines of some logs on the page of a GitHub run. The workflow uses it.
#
#   annotations.sh error FILE...      what failed: compile errors with their file and line first
#   annotations.sh notice FILE...     the same as a note, for tests that may fail
#   annotations.sh measured FILE...   what a container test measured

kind=$1
shift
files=()
for file in "$@"; do [ ! -f "$file" ] || files+=("$file"); done
[ ${#files[@]} -gt 0 ] || exit 0

if [ "$kind" = measured ]; then
  kind=notice
  lines=$(grep -hE 'measured: |^image: |parts passed' "${files[@]}")
else
  # Docker writes the number of the step and the time before every line of a build.
  plain() { sed -E 's/^#[0-9]+ ([0-9]+\.[0-9]+ )?//' "${files[@]}"; }
  lines=$(
    # A compile error and the line after it, which has the file and the line number, as one line.
    plain | awk '
      /^error(\[|:)/ { error = $0; next }
      error != "" && /--> / { sub(/^.*--> /, ""); print $0 ": " error; error = "" }'
    # The message of a panic is in the line after it.
    # Why an image does not build, when it is not a compile error.
    plain | grep -E '^why: |^ERROR: '
    plain | awk '/panicked at/ { place = $0; if ((getline message) > 0) print place " " message }'
    grep -hE '^test .* FAILED|(^|  )FAILED |: (is missing|the server uses)|^ +STREAM_.* is missing|^Diff in|does not build|parts passed' "${files[@]}"
    plain | grep -E '^error'
  )
fi
# GitHub shows ten for each step.
printf '%s\n' "$lines" | awk 'NF && !seen[$0]++' | head -10 | cut -c1-400 | sed "s/^/::$kind::/"
