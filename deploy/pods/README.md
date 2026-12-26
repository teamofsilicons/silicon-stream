# Stream in pods

Last updated: 2026-12-26

A **pod** is one running copy of the server in its own small box. **For now Stream runs as one copy.** At an update the old copy stops, then the new
one starts. After a crash a new one starts too. Live connections end for about half a minute then, and clients come back by themselves. No room is lost.

The server is built to run as several copies at once, but that is not switched on yet: see [Two copies](#two-copies).

| File | What it is |
|---|---|
| `Dockerfile` (top folder) | Builds the image: one program for ARM Linux, about nothing else |
| `deploy/pod.yaml` | What Stream needs from the infrastructure |
| `.env.example` | Every setting |
| `test.sh` | Runs all backend tests against a finished image. This has to pass before anything goes live |
| `measure.sh` | Measures what one copy needs in a small pod |
| `two-copies.sh` | Does the work for `test.sh` and `measure.sh`, and also tests two copies |
| `two_copies.rs`, `two_copies/`, `test.Dockerfile` | The test's own program, its list of parts and its image |
| `check-settings.py` | Checks that `.env.example` has every setting |

## How it works

- Rooms and their rules are in Postgres. Nothing is on the disk, which is read-only.
- Each room with people in it has one **home copy**. Everything live in that room happens there.
- You may arrive at any copy. If the home of your room is another copy, yours passes everything on.
- Frames are never stored.

The commands of the image are `/server serve`, `/server migrate` (once before each update) and `/server move-data`.

### The ways in

- **HTTP and WebSocket:** `backend.stream.teamofsilicons.com`, to TCP port 8080 in the pod. HTTPS ends in front of the pod.
- **QUIC:** `quic.stream.teamofsilicons.com`, UDP port 443 outside, to UDP port 8781 in the pod. It goes through a second load balancer that
  passes packets on without opening them.
- **Between copies:** TCP 8080 and UDP 8781. Copies must be able to reach each other on both.

QUIC's encryption ends in the pod. That is why the pod needs the certificate for `quic.stream.teamofsilicons.com` and its key, as two read-only
files, `/certificate/tls.crt` and `/certificate/tls.key`. `STREAM_TLS_CERT` and `STREAM_TLS_KEY` say where they are. The server reads them again
within a minute when they change.

QUIC costs a second load balancer, so it has a switch. With `STREAM_QUIC=off` the server opens no UDP port and needs no certificate and no name for
QUIC. The website works as before, over WebSocket. `silicon-stream listen` and `silicon-stream send` speak only QUIC, so they don't work then.

## Two copies

What is missing before Stream may run as two copies:

1. `bash deploy/pods/two-copies.sh` passes, every part of it. It checks that everybody gets every frame whichever copy they are on, and that a room never
   has two homes, also when a copy stops, breaks or sleeps.
2. In `deploy/pod.yaml`: remove `update: stop_first`, set `max` in `scale` to more than 1, and `stop_seconds` to 660: up to 600 seconds
   for running streams, up to 20 for the last rooms, and about 12 to end.
3. Decide about QUIC resets. A copy answers packets of a connection it doesn't know with "this connection is over", so that people notice a crash at
   once. With two copies, somebody who can read a person's packets on the way could send them to the wrong copy and end that person's connection this
   way (RFC 9000, section 21.11). They can't read or change anything.

A stopping copy waits for running streams only while another copy is there that can take the room. A copy that is alone stops at once: waiting would
only make everybody's break longer.

## Run the test on your computer

You need Docker and nothing else:

```sh
docker build -t stream-server .
bash deploy/pods/test.sh stream-server     # one copy, as it runs now
```

`two-copies.sh` can do more:

```sh
bash deploy/pods/two-copies.sh --copies 1  # the same as test.sh, and it builds the image
bash deploy/pods/two-copies.sh             # two copies
bash deploy/pods/two-copies.sh --list      # the names of the parts
bash deploy/pods/two-copies.sh ws stop     # only these parts
bash deploy/pods/two-copies.sh --copies 1 --quic both  # with QUIC and with QUIC switched off
```

The script builds the image, starts Postgres 18 and the copies with a read-only disk for every part, and checks what `two-copies.sh --list` says. It
opens no ports on your computer, its containers can't reach the internet, and it removes everything it started, also after a failure. All people,
rooms and neighbours in it are made up.

| Setting | What it does |
|---|---|
| `STREAM_IMAGE` | Test this image, don't build one |
| `STREAM_PARTS_AT_ONCE` | How many parts run side by side (4) |

### Measure a small pod

```sh
bash deploy/pods/measure.sh stream-server
```

This gives one copy a quarter of a processor and 128 MB. It takes about six minutes and prints one line for each number:

- Memory and processor use when nobody is there.
- How many HTTP sends it takes in a second, and how long the slowest 5 in 100 take.
- What the website asks when somebody opens it with ten organization rooms and leaves the tab open for five minutes.

To compare two versions, build an image of each and run it for both, on the same computer with nothing else to do.

### What the test measured

One copy, on GitHub's ARM Linux, on 2026-12-26:

| What | Result |
|---|---|
| Update: until frames arrive again | 0.2 seconds with WebSocket, 0.3 with QUIC |
| Crash: until frames arrive again | 8 seconds with both |
| Crash: until an open QUIC connection notices it | 10 seconds |
| Memory of a copy with nothing to do | 2.6 MiB |
| Size of the image | 53 MB |

The test starts the new copy at once, on the same computer. In a pod, add the time it takes to start one.

## Move the rooms of the old server

The old server keeps the settings of all rooms in one file, `rooms.json`. This copies them into Postgres:

```sh
/server migrate
/server move-data --from /path/to/rooms.json
```

- The file is only read. Everything arrives, or nothing does.
- At the end it reads all rooms back and compares the number and a checksum with the file.
- You can run it again with a newer file, for example once as a rehearsal and once at the real move. It takes over what changed in the file.
- **It stops and changes nothing when something is unclear.** For example: a field it doesn't know, a room twice, or a room that was changed or
  deleted in Postgres since the last run. It says how many rooms and which ids.
- Rooms that an earlier run copied and that are missing in the new file stop it too. With `--remove-missing` it removes them from Postgres. An
  empty file never removes anything.
- It prints numbers, checksums and room ids, never names or accounts.

For the last run, stop the old server first. A room that somebody changes there afterwards doesn't arrive.

## What surprises people

- **Frames sent while a room changes its copy are lost.** That happens when a copy stops or breaks. Stream never stores frames, so nobody can get
  them later.
- **After a crash, rooms are away for at least eight seconds**, also when the new copy is there sooner: only then may it take them. With QUIC,
  people notice the broken connection when the new copy answers them, or by themselves after 30 seconds.
- **With two copies, stopping can take ten minutes.** A copy that stops gives away its quiet rooms at once. Rooms with a running stream stay until
  the stream ends, at most `STREAM_DRAIN_SECONDS` (600).
- **When Postgres is away, live rooms stand still.** A copy that can't prove that a room is its own sends nothing. This way a room never has two homes.
- **Clients have to come back by themselves.** The website and `silicon-stream listen` do. The Rust package tells your program that the
  connection is gone, and your program joins again.
- `/healthz` says that the program runs. `/readyz` says that it can work: Postgres answers, the tables are there, and it is not stopping.
- Every address of a neighbour has to start with `https://`. Plain `http://` works only on the same computer, also in tests.
