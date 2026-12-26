#!/bin/bash
# Tests the finished image: one copy of it, or two against each other. It needs Docker and nothing else.
#
#   two-copies.sh              two copies, every part
#   two-copies.sh --copies 1   one copy, as Stream runs now: every part that needs no second one
#   two-copies.sh --list       the parts, and what each one checks
#   two-copies.sh ws stop      only these parts
#   two-copies.sh --quic off   with STREAM_QUIC=off: every part that needs no QUIC
#   two-copies.sh --quic both  with it and without it, side by side
#   two-copies.sh --measure    what one copy needs in a small pod. measure.sh shows only the numbers
#
#   STREAM_IMAGE=name          test this image, don't build one
#   STREAM_PARTS_AT_ONCE=4     how many parts run side by side
#
# Every part has its own small world: a container with the test program (it plays the people, the neighbours
# and the load balancers), Postgres, and the copies. They share the test program's network, which leads
# nowhere: no port is opened on this computer, and nothing can call anybody outside. The test program asks
# this script to start and stop containers: a line "@ ..." from it, one line back.
#
# Everything has the label stream-two-copies=<this run>, and is removed at the end, also after a failure.

set -u -o pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
postgres=postgres:18-alpine

# The parts for so many copies (or `measure`), with QUIC on or off.
parts() {
  awk -v copies="$1" -v quic="$2" '!/^#/ && index($2, copies) && (quic == "on" || $3 != "QUIC") { print $1 }' \
    "$here/two_copies/parts.txt"
}

# ---- one part: `two-copies.sh --one <run> <on|off>:<part>`, started by the script itself ----------------------------

base64_line() { base64 | tr -d '\n'; }

answer() {
  local verb=$1 n name out code setting
  shift
  case $verb in
    postgres)
      docker run -d --name "$world-postgres" "${labels[@]}" --network "container:$world" \
        --tmpfs /var/lib/postgresql -e POSTGRES_PASSWORD=test "$postgres" >/dev/null || return 1
      for n in $(seq 120); do
        docker exec "$world-postgres" pg_isready -q -h 127.0.0.1 -U postgres && { echo ok; return; }
        sleep 0.5
      done
      return 1
      ;;
    run) # a command of the image, to its end
      out=$(docker run --rm "${labels[@]}" "${pod[@]}" "$STREAM_IMAGE" "$@" 2>&1)
      code=$?
      echo "ok $code $(printf '%s' "$out" | base64_line)"
      ;;
    start) # a copy, with settings
      name=$world-copy$1
      shift
      local settings=()
      for setting in "$@"; do settings+=(-e "$setting"); done
      docker run -d --name "$name" "${labels[@]}" "${pod[@]}" "${settings[@]}" "$STREAM_IMAGE" serve >/dev/null || return 1
      echo ok
      ;;
    term) docker kill -s TERM "$world-copy$1" >/dev/null && echo ok ;;
    kill) docker kill "$world-copy$1" >/dev/null && echo ok ;;
    pause) docker pause "$world-copy$1" >/dev/null && echo ok ;;
    unpause) docker unpause "$world-copy$1" >/dev/null && echo ok ;;
    rm) docker rm -f -v "$world-copy$1" >/dev/null && echo ok ;;
    state) out=$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' "$world-copy$1") && echo "ok $out" ;;
    processor) # what its program has used until now, how many of that are a second, and the time
      # shellcheck disable=SC2016 # for awk, not for this shell
      out=$(docker run --rm "${labels[@]}" --network none --pid "container:$world-copy$1" --entrypoint sh "$run:test" \
        -c 'echo "$(awk "{ print \$14 + \$15 }" /proc/1/stat) $(getconf CLK_TCK) $(cut -d" " -f1 /proc/uptime)"') && echo "ok $out"
      ;;
    memory) out=$(docker stats --no-stream --format '{{.MemUsage}}' "$world-copy$1") && echo "ok $out" ;;
    logs) out=$(docker logs "$world-copy$1" 2>&1 | base64_line) && echo "ok $out" ;;
    sql) out=$(printf '%s' "$1" | base64 -d | docker exec -i "$world-postgres" psql -U postgres -Atq | base64_line) && echo "ok $out" ;;
    *) return 1 ;;
  esac
}

one() {
  local quic=${1%%:*} part=${1#*:} line started=$SECONDS code
  local shown=$part
  [ "$quic" = on ] || shown=$part/no-quic
  world=$run-$quic-$part
  # The second one is for this part alone: names are not enough, `race` is also the start of `race-quic`.
  labels=(--label "$label" --label "stream-part=$world")
  # The server's image runs the way a pod does: read-only disk, no rights, little memory.
  pod=(--read-only --cap-drop ALL --security-opt no-new-privileges ${STREAM_POD_SIZE:---memory 512m} --network "container:$world"
    -v "$world-shared:/shared:ro" -e STREAM_COPY_SECRET
    -e "DATABASE_URL=postgres://postgres:test@127.0.0.1:5432/postgres")
  docker volume create "${labels[@]}" "$world-shared" >/dev/null || exit 1
  local own=()
  if [ "$quic" = on ]; then
    # The test program makes the certificate. Every copy finds it where a pod has it.
    docker volume create "${labels[@]}" "$world-certificate" >/dev/null || exit 1
    own=(-v "$world-certificate:/certificate")
    pod+=(-v "$world-certificate:/certificate:ro")
  fi
  # Open for reading and writing, so that nobody waits for the other end.
  mkfifo "$STREAM_TEST_DIR/$quic-$part" && exec 3<>"$STREAM_TEST_DIR/$quic-$part" || exit 1
  docker run -i --name "$world" "${labels[@]}" --network none --add-host quic.stream.test:127.0.0.1 \
    -e "STREAM_QUIC=$quic" -e STREAM_TEST_COPIES -v "$world-shared:/shared" ${own[@]+"${own[@]}"} "$run:test" "$part" <"$STREAM_TEST_DIR/$quic-$part" 2>&1 |
    while IFS= read -r line; do
      case $line in
        "@ "*)
          # shellcheck disable=SC2086 # words on purpose: no setting here has a space
          answer ${line#@ } >&3 || echo "failed" >&3
          ;;
        *) printf '%-17s  %s\n' "$shown" "$line" ;;
      esac
    done
  code=$?
  if [ $code = 0 ]; then line=passed; else line=FAILED; fi
  echo "$line $shown ($((SECONDS - started)) s)" >>"$STREAM_TEST_DIR/results"
  # What this part made is not needed any more. The rest of the run goes on.
  local names
  names=$(docker ps -aq --filter "label=stream-part=$world")
  # shellcheck disable=SC2086
  [ -z "$names" ] || docker rm -f -v $names >/dev/null 2>&1
  exit $code
}

if [ "${1:-}" = --one ]; then
  run=$2
  label=stream-two-copies=$run
  one "$3"
fi

# ---- the whole run -----------------------------------------------------------------------------------------

modes=on
export STREAM_TEST_COPIES=2
which=
while [ $# -gt 0 ]; do
  case "$1 ${2:-}" in
    "--list "*) cat "$here/two_copies/parts.txt"; exit ;;
    "--copies 1" | "--copies 2") STREAM_TEST_COPIES=$2 ;;
    "--quic on" | "--quic off") modes=$2 ;;
    "--quic both") modes="on off" ;;
    "--measure "*)
      # The smallest pod we want to run in.
      which=measure STREAM_TEST_COPIES=1
      export STREAM_POD_SIZE="--cpus 0.25 --memory 128m"
      shift
      continue
      ;;
    --*) echo "--list, --copies 1, --copies 2, --quic on, --quic off, --quic both or --measure" >&2; exit 2 ;;
    *) break ;;
  esac
  shift 2
done
which=${which:-$STREAM_TEST_COPIES}
for name in "$@"; do
  # Leaving out what somebody asked for by name would look like a passed test.
  for mode in $modes; do
    grep -qxe "$name" <(parts "$which" "$mode") ||
      { echo "no such part with $STREAM_TEST_COPIES copies and QUIC $mode: $name. Try --list" >&2; exit 2; }
  done
done
wanted=()
for mode in $modes; do
  while IFS= read -r name; do
    [ $# = 0 ] || grep -qxe "$name" <(printf '%s\n' "$@") || continue
    wanted+=("$mode:$name")
  done < <(parts "$which" "$mode")
done
[ ${#wanted[@]} -gt 0 ] || { echo "there is nothing to test" >&2; exit 2; }
docker version >/dev/null || { echo "Docker does not answer" >&2; exit 1; }

run=stream-two-copies-$$-$RANDOM
label=stream-two-copies=$run
STREAM_TEST_DIR=$(mktemp -d)
export STREAM_TEST_DIR

clean_up() {
  trap - EXIT INT TERM
  local ids
  # Only the parts of this run. They would start new containers.
  pkill -f -- "--one $run" 2>/dev/null
  ids=$(docker ps -aq --filter "label=$label" --filter status=paused)
  # shellcheck disable=SC2086
  [ -z "$ids" ] || docker unpause $ids >/dev/null 2>&1
  ids=$(docker ps -aq --filter "label=$label")
  # shellcheck disable=SC2086
  [ -z "$ids" ] || docker rm -f -v $ids >/dev/null 2>&1
  ids=$(docker volume ls -q --filter "label=$label")
  # shellcheck disable=SC2086
  [ -z "$ids" ] || docker volume rm -f $ids >/dev/null 2>&1
  ids=$(docker image ls -q "$run")
  # shellcheck disable=SC2086
  [ -z "$ids" ] || docker image rm -f $ids >/dev/null 2>&1
  rm -rf "$STREAM_TEST_DIR"
}
trap clean_up EXIT
trap 'exit 130' INT TERM

# Good only for this run. Never on a command line.
STREAM_COPY_SECRET=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
export STREAM_COPY_SECRET

# Says why an image does not build: the whole end of Docker's output, and its last lines marked with "why:".
no_image() {
  sed -E 's/^#[0-9]+ ([0-9]+\.[0-9]+ )?//' "$2" >"$2.plain"
  tail -400 "$2.plain"
  echo "the $1 does not build"
  grep -vE '^(-+|[[:space:]]*|DONE.*|CANCELED)$' "$2.plain" | tail -4 | sed 's/^/why: /'
  exit 1
}

echo "building"
docker build --progress=plain -t "$run:test" -f "$here/test.Dockerfile" "$root" >"$STREAM_TEST_DIR/build-test" 2>&1 &
building=$!
if [ -z "${STREAM_IMAGE:-}" ]; then
  export STREAM_IMAGE=$run:server
  docker build --progress=plain -t "$STREAM_IMAGE" "$root" >"$STREAM_TEST_DIR/build-server" 2>&1 ||
    no_image "server's image" "$STREAM_TEST_DIR/build-server"
fi
export STREAM_IMAGE
wait $building || no_image "test's image" "$STREAM_TEST_DIR/build-test"
docker image inspect "$postgres" >/dev/null 2>&1 || docker pull -q "$postgres" >/dev/null || exit 1
echo "image: $(docker image inspect -f '{{.Architecture}}, {{.Size}} bytes, user {{.Config.User}}' "$STREAM_IMAGE")"

printf '%s\n' "${wanted[@]}" | xargs -P "${STREAM_PARTS_AT_ONCE:-4}" -n 1 bash "$here/two-copies.sh" --one "$run" &
wait $!

echo
sort "$STREAM_TEST_DIR/results"
passed=$(grep -c '^passed ' "$STREAM_TEST_DIR/results")
echo "$passed of ${#wanted[@]} parts passed, with $STREAM_TEST_COPIES copies"
[ "$passed" = "${#wanted[@]}" ]
