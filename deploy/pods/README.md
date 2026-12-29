# Stream in pods

Last updated: 2026-12-29

A **pod** is one running copy of the server in its own small box. **Stream can run as one to six copies**, depending on how much there is to do.
Production keeps it at one for now (`apps/stream/production/settings.yaml` in silicon-infrastructure).
At an update the new copy starts next to the old one, which then gives its rooms away. After a crash another copy takes over. Clients come
back by themselves, and no room is lost.

| File | What it is |
|---|---|
| `Dockerfile` (top folder) | Builds the image: one program for ARM Linux, about nothing else |
| `deploy/pod.yaml` | What Stream needs from the infrastructure |
| `.env.example` | Every setting |
| `test.sh` | Runs all backend tests against a finished image: one copy, two copies, and one copy without QUIC. This has to pass before anything goes live |
| `two-copies.sh` | Does the work for `test.sh`, and can also run only some parts |
| `two_copies.rs`, `two_copies/`, `test.Dockerfile` | The test's own program, its list of parts and its image |
| `check-settings.py` | Checks that `.env.example` has every setting |
| `backend-changed.sh` | Tells GitHub whether a change needs the Rust tests at all |
| `annotations.sh` | Shows on GitHub's page what failed |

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

## Several copies

- **A room with people in it lives on one copy.** That copy proves to Postgres every two seconds that it is still there. When it can't, it sends nothing
  more, and another copy may take the room after eight seconds. So a room never has two homes.
- **A stopping copy gives its quiet rooms away at once**, one after the other. Rooms with a running stream stay until the stream ends, at most
  `STREAM_DRAIN_SECONDS` (600). `stop_seconds` is 660: up to 20 seconds more for the last rooms, and about 12 to end.
- **A copy that is alone stops at once.** Nobody could take its rooms, so waiting would only make everybody's break longer.
- **The load balancer for QUIC must fit this.** After a copy begins to stop, packets of open connections have to reach it for 660 seconds more
  (AWS calls this the deregistration delay; its default is 300).
- **Packets that reach the wrong copy get no answer** while the right one is alive. An answer would end the connection, and somebody who can read a
  person's packets could use that against them. The price: when a person's address changes and the load balancer picks another copy, a QUIC
  connection ends after 30 silent seconds, not at once.

## What GitHub does

- **A pull request to `staging`, and every push to it:** GitHub builds the image and runs `test.sh` with it (`.github/workflows/backend.yml`), and it
  runs the Rust tests if something in the backend changed (`.github/workflows/pod.yml`). After a push it also stores the tested image.
- **A pull request to `main`** passes only when it comes from `staging` and the image of that commit passed
  (`.github/workflows/main-source.yml`). The merge brings exactly this image live, without building it again, but only when the variable `SILICON_DEPLOYS` is `on`.

## Run the test on your computer

You need Docker and nothing else:

```sh
docker build -t stream-server .
bash deploy/pods/test.sh stream-server     # everything
```

`two-copies.sh` can do more:

```sh
bash deploy/pods/two-copies.sh             # two copies, and it builds the image
bash deploy/pods/two-copies.sh --copies 1  # one copy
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

### What it measured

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
- **After a crash, rooms are away for about eight seconds**, also when another copy is already there: only then may it take them. With QUIC,
  people notice the broken connection when another copy answers them, or by themselves after 30 seconds.
- **When Postgres is away, live rooms stand still.** A copy that can't prove that a room is its own sends nothing. This way a room never has two homes.
- **Clients have to come back by themselves.** The website and `silicon-stream listen` do. The Rust package tells your program that the
  connection is gone, and your program joins again.
- `/healthz` says that the program runs. `/readyz` says that it can work: Postgres answers, the tables are there, and it is not stopping.
- Every address of a neighbour has to start with `https://`. Plain `http://` works only on the same computer, also in tests.
