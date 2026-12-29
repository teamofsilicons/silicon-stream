# Deploying the Silicon Stream server

Last updated: 2026-12-29

## What this is

The backend runs in pods: `pod.yaml` says what it needs, and [pods/README.md](pods/README.md) explains how it
runs, how it is tested and how GitHub releases it. It answers at <https://backend.stream.teamofsilicons.com>
(HTTPS and WebSocket) and `quic.stream.teamofsilicons.com` (QUIC, UDP 443). The website is on Vercel (see
[web/](../web/README.md)).

The other files in this folder belong to the old host, a single AWS server.

**They can't install the current server.** It keeps rooms in Postgres, so outside development it does not start
without `DATABASE_URL` and `STREAM_COPY_SECRET`, and `stream.env` has neither.

## Check the live server

- `verify-ws.mjs` joins a room over WebSocket, sends a frame and waits for one.
- `verify-interface.mjs` tries the public API from another site's page.

Each file's first lines say how to run it. Both make real calls to the live service.

## The old host

| What | File |
|---|---|
| The host: network, role, release bucket | `stack.json` (CloudFormation) |
| Pack the program, Caddy and the files below | `package.py` |
| Run a script on the host | `ssm.py`; `ssm-install.sh.tmpl` is the install script |
| Install on the host, check it, start it | `install.py` |
| Copy renewed certificates to the relay | `certsync.py` |
| Settings of the relay and of Caddy | `stream.env`, `Caddyfile`, `systemd/` |
| Add DNS records | `dns.py` |

Test the scripts from the repo root, with nothing sent to AWS:

```sh
python3 -m unittest discover -s deploy -p 'test_*.py'
```

- **Host:** CloudFormation stack `silicon-stream-production` in **us-west-2**: one t4g.micro (Ubuntu 24.04 ARM64)
  with an Elastic IP, open only for TCP 80 and 443 and UDP 443. The root volume is encrypted and kept on
  termination. Administration uses SSM only; there is no SSH.
- **Secret:** `ACCOUNTS_APP_SECRET`, in Secrets Manager as `silicon-stream/production/runtime`.
- **Caddy** ends TLS and passes HTTP and WebSocket on to `127.0.0.1:8780`. HTTP/3 is off, because UDP 443
  belongs to the relay.
- **Certificate:** `certsync.py` copies Caddy's certificate to `/etc/silicon-stream/tls/` when it changes, and
  the relay reads it again within a minute.
- **Rooms:** their names and rules are in `/var/lib/silicon-stream/rooms.json`, on the root volume only. Frames are
  never stored. [Move the rooms of the old server](pods/README.md#move-the-rooms-of-the-old-server) copies
  the file into Postgres.

Look at the host, with `INSTANCE` from the stack's outputs:

```sh
export AWS_PROFILE=silicon-deployment AWS_REGION=us-west-2
python3 deploy/ssm.py $INSTANCE <(printf 'systemctl status silicon-stream silicon-stream-caddy --no-pager\njournalctl -u silicon-stream -n 50 --no-pager\nfree -m\n')
```

## Things that surprise people

- **`dns.py` is for the old host.** It adds `backend.stream` as an A record with the host's address, but that name
  now leads to the pods. A conflicting record stops it, and without `--apply` it only shows its plan.
- **Namecheap replaces the whole DNS zone on every write,** so never run two DNS writers at once.
- **A release number of `package.py` is a hash of the packed files,** not a Git commit.
- **`verification-*.json` files name account resources.** They stay on the deploying machine, out of Git.
