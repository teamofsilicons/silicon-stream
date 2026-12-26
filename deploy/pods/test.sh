#!/bin/bash
# All backend tests against a finished image, with one command. This has to pass before anything goes live.
#
#   deploy/pods/test.sh IMAGE
#
# It ends with 0 only when every part passed, and never when it tested nothing. It needs Docker.
# two-copies.sh does the work and says what is in it.

set -u
if [ $# != 1 ] || [ -z "$1" ]; then
  echo "usage: deploy/pods/test.sh IMAGE" >&2
  exit 2
fi
docker image inspect "$1" >/dev/null || { echo "there is no image $1 on this machine" >&2; exit 1; }
export STREAM_IMAGE=$1
here=$(dirname "$0")

# All three run, also after one that failed: one run shows everything that is wrong.
failed=()
run() {
  echo "==== $1"
  bash "$here/two-copies.sh" "${@:2}" || failed+=("$1")
  echo
}
run "one copy" --copies 1
run "two copies" --copies 2
run "one copy without QUIC" --copies 1 --quic off

if [ ${#failed[@]} != 0 ]; then
  printf 'FAILED %s\n' "${failed[@]}"
  exit 1
fi
echo "everything passed"
