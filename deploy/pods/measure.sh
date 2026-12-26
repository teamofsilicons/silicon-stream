#!/bin/bash
# What one copy needs in a small pod: a quarter of a processor and 128 MB, with Postgres beside it.
#
#   deploy/pods/measure.sh IMAGE
#
# It takes about six minutes and needs Docker. Each number is one line that starts with "measured:". To compare two
# states, run it for both images, best on the same computer with nothing else to do.

set -eu -o pipefail
if [ $# != 1 ] || [ -z "$1" ]; then
  echo "usage: deploy/pods/measure.sh IMAGE" >&2
  exit 2
fi
docker image inspect "$1" >/dev/null || { echo "there is no image $1 on this machine" >&2; exit 1; }
# Without the name of the part before each number.
STREAM_IMAGE=$1 bash "$(dirname "$0")/two-copies.sh" --measure |
  awk '{ sub(/^measure-[a-z]+ +measured: /, "measured: "); print; fflush() }'
