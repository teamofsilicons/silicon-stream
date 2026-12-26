# Deploying the Silicon Stream server

Last updated: 2026-12-26

## What this is

Everything that puts the backend (`crates/stream-server`) on its AWS host and points DNS at it. A person
or an agent runs it by hand; merging to `main` deploys nothing. The website is not here: it is on Vercel
(see [web/](../web/README.md)).

The relay runs at <https://backend.stream.teamofsilicons.com>: HTTPS and WebSocket on TCP 443, QUIC on UDP 443.

## How it works

Build the server for the host, pack it, upload it, and let the host install it:

| Step | File |
|---|---|
| Describe the host (network, role, release bucket) | `stack.json` (CloudFormation) |
| Pack the program, Caddy and the files below | `package.py` |
| Send the install script to the host | `ssm.py` with `ssm-install.sh.tmpl` |
| Install on the host, check it, start it | `install.py` |
| Copy renewed certificates to the relay | `certsync.py` |
| Settings of the relay and of Caddy | `stream.env`, `Caddyfile`, `systemd/` |
| Add DNS records | `dns.py` |
| Check the live server | `verify-ws.mjs`, `verify-interface.mjs` |

Test the scripts from the repo root, with nothing sent to AWS:

```sh
python3 -m unittest discover -s deploy -p 'test_*.py'
```

**Settings and addresses:** `stream.env` holds the relay's settings, without secrets. The public host name
is written in many files here, so change them together: `grep -rl backend.stream deploy` lists them. The one
secret, `ACCOUNTS_APP_SECRET`, is in AWS Secrets Manager.

**Where data is kept:** room names and rules, in `/var/lib/silicon-stream/rooms.json` on the host.
Frames are never stored.

**Things that surprise people:**

- UDP 443 belongs to the relay, so Caddy must keep HTTP/3 off.
- Without a certificate the relay does not start. It starts by itself when Caddy gets the first one.
- A release number is a hash of the packed files, not a Git commit.
- Namecheap replaces the whole DNS zone on every write, so never run two DNS writers at once.
- `verification-*.json` files name account resources. They stay on the deploying machine, out of Git.

## Pieces

- **One host**: CloudFormation stack `silicon-stream-production` (`stack.json`), region
  **us-west-2**: an on-demand t4g.micro (Ubuntu 24.04
  ARM64, encrypted 16 GiB gp3 root volume kept on termination, IMDSv2 only, termination protection
  on), an Elastic IP (in the stack outputs), a security group open only for TCP 80 and 443 and UDP 443, an
  instance role (SSM, read the runtime secret, read `releases/*` in the release bucket) and the
  private, encrypted, versioned release bucket (names and ids are in the stack's outputs).
  The runtime secret is `silicon-stream/production/runtime` in Secrets Manager
  (JSON `{"ACCOUNTS_APP_SECRET": …}` for the Accounts app `silicon-stream`). Administration uses
  SSM only; there is no SSH. Everything is tagged `Project=silicon-stream`.
- **Why us-west-2, on-demand.** us-east-2's on-demand standard vCPU quota (16) was full
  and it had no t4g.micro spot capacity in any zone at the time.
  The template still supports `MarketType=spot` (persistent, stops on interruption, never above the
  on-demand price) and an empty `SubnetId` (EC2 picks a default subnet in any zone); termination
  protection is off for spot, which EC2 does not allow. Changing `MarketType` replaces the
  instance: copy `/var/lib/silicon-stream/rooms.json` first and run the install on the new one
  (the EIP stays with the stack, so DNS stays).
- **Caddy** (`Caddyfile`, installed as `/etc/silicon-stream-caddy/Caddyfile`, user `stream-caddy`) terminates TLS for backend.stream.teamofsilicons.com,
  gets the certificate (Let's Encrypt; ZeroSSL as Caddy's fallback) and proxies HTTP/1.1 and
  WebSocket to `127.0.0.1:8780`. HTTP/3 is off so UDP 443 stays free for QUIC. Its admin API is a
  Unix socket in `/run/silicon-stream-caddy/`.
- **stream-server** (`systemd/silicon-stream.service`, user `stream`, hardened unit, may bind 443
  through `CAP_NET_BIND_SERVICE` only): settings in `stream.env` (installed as
  `/etc/silicon-stream/stream.env`), the Accounts app secret in `/etc/silicon-stream/secret.env`
  (root:stream 0640, fetched from Secrets Manager `silicon-stream/production/runtime` at install;
  never in command text or logs). Room configurations persist in
  `/var/lib/silicon-stream/rooms.json`. `STREAM_MAX_CONNECTIONS=3000` and `MemoryMax=700M` keep the
  1 GiB host safe: an idle WebSocket viewer takes about 140 KB (Caddy 115, stream-server 23), an
  idle QUIC session about 58 KB (measured on macOS).
- **Certificate sync** (`certsync.py`, `silicon-stream-certsync.{service,path,timer}`): copies
  Caddy's newest certificate and key for the host to `/etc/silicon-stream/tls/` (root:stream 0640,
  atomic, only on change) when Caddy writes them, and every 6 hours as a backstop. stream-server
  reloads changed certificate files within 60 s (`CertStore::watch`), so a renewal needs no
  restart. The server unit starts only once the certificate exists; the first sync starts it.

## Release

The public API guide is available at `/v1/interface.md`, with the HTTP contract at `/openapi.json` and the realtime protocol at `/v1/protocol.md`. Publish the guide URL in the Stream app’s Interface settings. The relay uses `ACCOUNTS_APP_SECRET` for app-token introspection and user-bound Contacts proofs. Organization access comes from the work account’s Stream token. `SILICON_ACCOUNTS_BACKEND_URL`, `SILICON_CONTACTS_BACKEND_URL` and `SILICON_ORGANIZATIONS_BACKEND_URL` default to the production services; the issuer and signing keys come from the `/.well-known/openid-configuration` of the Accounts service.

The runtime settings enable Ting invitations with `SILICON_TING_BACKEND_URL`; their links
lead to `SILICON_STREAM_URL` (the website). They reuse the Stream app's existing Accounts secret. The first
owner invitation registers `silicon-stream.roomInvitation` through a `types.manage` app
proof; the recipient must explicitly enable Stream notifications. No stored account
subscription is created just by deploying or opening a room. To disable notifications
without affecting relay traffic, remove `SILICON_TING_BACKEND_URL` and restart Stream.

1. Build on this Mac (Zig 0.16 ships with the cargo-zigbuild tool):

   ```sh
   export PATH="$HOME/.local/share/uv/tools/cargo-zigbuild/lib/python3.14/site-packages/ziglang:$PATH"
   CARGO_TARGET_DIR=target/deploy cargo zigbuild --locked --release -p silicon-stream-server \
     --target aarch64-unknown-linux-gnu.2.34
   python3 -m unittest discover -s deploy -p 'test_*.py'
   python3 deploy/package.py
   ```

   `package.py` bundles the binary, checksum-pinned Caddy 2.11.7 (`.dev/production/`, SHA-256 and
   upstream SHA-512 checked) and this directory's host files, records every file's SHA-256 in
   `build.json`, and writes `.dev/production/<revision>.tar.gz` and `release.json`. The
   revision is a hash of the bundled files, not a Git commit.

2. Upload and install:

   ```sh
   export AWS_PROFILE=silicon-deployment AWS_REGION=us-west-2
   output() { aws cloudformation describe-stacks --stack-name silicon-stream-production --output text \
     --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue"; }
   BUCKET=$(output ReleaseBucket) INSTANCE=$(output InstanceId)
   aws s3 cp .dev/production/$REV.tar.gz s3://$BUCKET/releases/$REV.tar.gz
   # deploy/ssm-install.sh.tmpl with REV, SHA256, BUCKET filled in, then:
   python3 deploy/ssm.py $INSTANCE /path/to/filled-script.sh
   ```

   `--cert-wait` (default 300 s) bounds the wait for Caddy's first certificate. Without one (DNS not
   in place yet) the install still finishes, with `deployed.json` status `waiting_for_certificate`:
   everything is enabled, and the certificate watch starts stream-server when Caddy writes it.

   The SSM script downloads the archive, checks its SHA-256 **before extracting anything**,
   extracts it into `/opt/silicon-stream/releases/<revision>/` and runs `install.py` from there.
   The installer checks every bundled file against `build.json`, writes the configuration, units
   and secret file, switches `/opt/silicon-stream/current`, restarts Caddy, waits for the
   certificate, syncs it, (re)starts stream-server and checks `/healthz`, `/v1/meta` (QUIC host
   backend.stream.teamofsilicons.com, port 443) and public HTTPS. The installed and previous release
   are in `/etc/silicon-stream/deployed.json` and `/opt/silicon-stream/previous-release`. To roll
   back, point `current` at the previous release and restart `silicon-stream`.

## DNS

`stream` (A 76.76.21.21) is live. `backend.stream` (A record with the Elastic IP) has to be added before a release
that answers to it is installed: Caddy cannot get the certificate until the name points at the host.
The relay then stops answering to its earlier name, `api.stream`, whose record can be removed by hand.

`dns.py` owns both Stream hosts and adds only them to the Namecheap zone: `backend.stream` (A, the
EIP) and `stream` (the website on Vercel project `silicon-stream-web`: `--web-a 76.76.21.21`, what
Vercel asks for, or `--web-cname` with a project-specific vercel-dns target). It is the only DNS
writer for Stream:

```sh
python3 deploy/dns.py --api-ip $EIP --web-a 76.76.21.21          # dry run
python3 deploy/dns.py --api-ip $EIP --web-a 76.76.21.21 --apply  # write and verify
```

It reads the zone, snapshots it privately under
`.dev/production/dns-*`, plans only additions (a conflicting record stops it), re-reads right
before writing, and verifies afterwards that every other record and the mail mode are unchanged.
Dry run by default; `--apply` writes. Credentials come from `~/.config/namecheap-cli/config.json`
and are never printed; `ClientIp` is this machine's current public IP (`--client-ip` overrides).
Namecheap answers only whitelisted source IPs (error 1011150 otherwise). This Mac's egress rotates
across a pool of addresses per connection, so a single whitelisted address is not enough: either
whitelist the addresses in use, run from a host with a fixed address, or add the records by hand
in the Namecheap dashboard (Advanced DNS: `A backend.stream` with the Elastic IP, `A stream 76.76.21.21`).
Namecheap replaces the whole zone, so never run two DNS writers at once.

## Operate

```sh
python3 deploy/ssm.py $INSTANCE <(printf 'systemctl status silicon-stream silicon-stream-caddy --no-pager\njournalctl -u silicon-stream -n 50 --no-pager\nfree -m\n')
curl -s https://backend.stream.teamofsilicons.com/v1/meta
```

Backups: the only state is `rooms.json` (room names and rules; frames are never stored). It is
on the retained, encrypted root volume; there is no separate backup.
