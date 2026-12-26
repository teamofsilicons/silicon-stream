#!/bin/bash
# All backend tests against a finished image, with one command. This has to pass before anything goes live.
#
#   deploy/pods/test.sh IMAGE
#
# It ends with 0 only when every part passed, and never when it tested nothing. It needs Docker.
# It runs one copy, as Stream runs now. two-copies.sh says what is in it, and also tests two copies.

set -eu
if [ $# != 1 ] || [ -z "$1" ]; then
  echo "usage: deploy/pods/test.sh IMAGE" >&2
  exit 2
fi
docker image inspect "$1" >/dev/null || { echo "there is no image $1 on this machine" >&2; exit 1; }
STREAM_IMAGE=$1 exec bash "$(dirname "$0")/two-copies.sh" --copies 1 --quic on
