#!/usr/bin/python3
"""Install a verified Silicon Stream release on its Ubuntu 24.04 ARM64 host (run as root via SSM).

The SSM step downloads the archive, checks its SHA-256 and only then extracts it into
/opt/silicon-stream/releases/<revision>/ and runs this file from there. This script checks every
bundled file against build.json, writes the configuration and units, fetches the Accounts app
secret from Secrets Manager into a root:stream 0640 file (never printed), switches the `current`
link, starts Caddy, waits for its certificate, and starts stream-server once the certificate is
in place. It prints one JSON line of non-secret results.
"""
import argparse
import grp
import hashlib
import json
import os
from pathlib import Path
import pwd
import re
import shutil
import subprocess
import time
import urllib.request

ROOT = Path("/opt/silicon-stream")
ETC = Path("/etc/silicon-stream")
CADDY_ETC = Path("/etc/silicon-stream-caddy")
CADDY_HOME = Path("/var/lib/stream-caddy")
HOST = "backend.stream.teamofsilicons.com"
UNITS = [
    "silicon-stream.service",
    "silicon-stream-caddy.service",
    "silicon-stream-certsync.service",
    "silicon-stream-certsync.path",
    "silicon-stream-certsync.timer",
]
AWS = "/snap/bin/aws"


def run(*args, **kwargs):
    return subprocess.run(args, check=True, **kwargs)


def digest(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def put(path, data, mode, uid=0, gid=0):
    """Atomically writes `data` (bytes) with the given owner and mode."""
    path = Path(path)
    temporary = path.with_name("." + path.name + ".new")
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    try:
        os.write(fd, data)
        os.fchown(fd, uid, gid)
        os.fchmod(fd, mode)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(temporary, path)


def env_line(key, value):
    if not re.fullmatch(r"[A-Z][A-Z0-9_]*", key) or any(c in value for c in "\n\r\0\"\\$`"):
        raise ValueError("Invalid environment field")
    return f'{key}="{value}"\n'


def system_user(name, home):
    try:
        pwd.getpwnam(name)
    except KeyError:
        run("useradd", "--system", "--user-group", "--home-dir", str(home), "--no-create-home",
            "--shell", "/usr/sbin/nologin", name)


def wait_for(check, seconds, what):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(3)
    raise RuntimeError("Timed out waiting for " + what)


def get(url):
    try:
        with urllib.request.urlopen(url, timeout=3) as response:
            return response.status, response.read()
    except Exception:
        return None, b""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--sha256", required=True, help="the archive's SHA-256, already checked by the SSM step")
    parser.add_argument("--secret", required=True, help="Secrets Manager id of silicon-stream/production/runtime")
    parser.add_argument("--region", default="us-west-2")
    parser.add_argument("--cert-wait", type=int, default=300,
                        help="seconds to wait for Caddy's certificate; without one (DNS not set yet) the install "
                             "finishes with the server waiting, and the certificate watch starts it later")
    args = parser.parse_args()
    if os.geteuid() != 0:
        raise SystemExit("Run as root")
    os.umask(0o022)
    if not re.fullmatch(r"[0-9a-f]{16,64}", args.revision):
        raise ValueError("Unexpected revision")
    release = Path(__file__).resolve().parent
    if release != ROOT / "releases" / args.revision:
        raise ValueError("Run install.py from /opt/silicon-stream/releases/<revision>/")
    if os.uname().machine != "aarch64":
        raise ValueError("Expected an ARM64 host")
    manifest = json.loads((release / "build.json").read_text())
    if manifest["revision"] != args.revision:
        raise ValueError("Release revision mismatch")
    for name, expected in manifest["files"].items():
        if digest(release / name) != expected:
            raise ValueError("Bundled file checksum mismatch: " + name)
    run("cloud-init", "status", "--wait", stdout=subprocess.DEVNULL)

    system_user("stream", "/var/lib/silicon-stream")
    system_user("stream-caddy", CADDY_HOME)
    stream_gid = grp.getgrnam("stream").gr_gid
    caddy = pwd.getpwnam("stream-caddy")
    ETC.mkdir(mode=0o750, exist_ok=True)
    os.chown(ETC, 0, stream_gid)
    os.chmod(ETC, 0o750)
    CADDY_HOME.mkdir(mode=0o700, exist_ok=True)
    os.chown(CADDY_HOME, caddy.pw_uid, caddy.pw_gid)
    os.chmod(CADDY_HOME, 0o700)
    run("chmod", "-R", "go-w,a+rX", str(release))

    # The Accounts app secret: Secrets Manager -> root:stream 0640. Never on stdout or in logs.
    raw = subprocess.run([AWS, "secretsmanager", "get-secret-value", "--region", args.region,
                          "--secret-id", args.secret, "--query", "SecretString", "--output", "text"],
                         check=True, capture_output=True, text=True).stdout
    secret = json.loads(raw)
    app_secret = secret.get("ACCOUNTS_APP_SECRET", "")
    if not re.fullmatch(r"[A-Za-z0-9_\-]{20,200}", app_secret):
        raise ValueError("The runtime secret has no usable ACCOUNTS_APP_SECRET")
    put(ETC / "secret.env", env_line("ACCOUNTS_APP_SECRET", app_secret).encode(), 0o640, 0, stream_gid)
    del raw, secret, app_secret
    put(ETC / "stream.env", (release / "stream.env").read_bytes(), 0o640, 0, stream_gid)
    # Caddy's own directory: /etc/silicon-stream (root:stream 0750) is closed to stream-caddy.
    CADDY_ETC.mkdir(mode=0o755, exist_ok=True)
    os.chmod(CADDY_ETC, 0o755)
    put(CADDY_ETC / "Caddyfile", (release / "Caddyfile").read_bytes(), 0o644)
    (ETC / "Caddyfile").unlink(missing_ok=True)
    for unit in UNITS:
        put(Path("/etc/systemd/system") / unit, (release / "systemd" / unit).read_bytes(), 0o644)

    current = ROOT / "current"
    previous = str(current.resolve()) if current.is_symlink() else None
    upgrade = previous is not None and previous != str(release)
    run("runuser", "-u", "stream-caddy", "--", "env", f"HOME={CADDY_HOME}", str(release / "bin/caddy"), "validate",
        "--config", str(CADDY_ETC / "Caddyfile"), "--adapter", "caddyfile",
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd="/")
    following = ROOT / "current.next"
    following.unlink(missing_ok=True)
    following.symlink_to(release)
    os.replace(following, current)
    if previous:
        (ROOT / "previous-release").write_text(previous + "\n")

    run("systemctl", "daemon-reload")
    run("systemctl", "enable", "silicon-stream.service", "silicon-stream-caddy.service",
        "silicon-stream-certsync.path", "silicon-stream-certsync.timer")
    run("systemctl", "restart", "silicon-stream-caddy.service")
    run("systemctl", "start", "silicon-stream-certsync.path", "silicon-stream-certsync.timer")

    store = CADDY_HOME / ".local/share/caddy/certificates"
    record = {"revision": args.revision, "archive_sha256": args.sha256, "previous": previous,
              "installed_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "files": manifest["files"]}
    try:
        wait_for(lambda: any(store.glob(f"*/{HOST}/{HOST}.crt")), args.cert_wait, "Caddy's certificate for " + HOST)
    except RuntimeError:
        # No certificate yet (DNS for the host not in place): everything is installed and enabled;
        # silicon-stream-certsync.path starts the server as soon as Caddy writes the certificate.
        record["status"] = "waiting_for_certificate"
        put(ETC / "deployed.json", (json.dumps(record, indent=2) + "\n").encode(), 0o640, 0, stream_gid)
        print(json.dumps({"installed_revision": args.revision, "upgrade": upgrade, "waiting_for_certificate": True}))
        return
    run("python3", str(release / "certsync.py"), stdout=subprocess.DEVNULL)
    if upgrade:
        run("systemctl", "restart", "silicon-stream.service")
    else:
        run("systemctl", "start", "silicon-stream.service")
    wait_for(lambda: get("http://127.0.0.1:8780/healthz")[0] == 200, 60, "stream-server readiness")
    status, body = get("http://127.0.0.1:8780/v1/meta")
    meta = json.loads(body) if status == 200 else {}
    if meta.get("quic", {}).get("host") != HOST or meta.get("quic", {}).get("port") != 443:
        raise RuntimeError("Unexpected /v1/meta: " + body.decode(errors="replace")[:300])
    wait_for(lambda: get(f"https://{HOST}/healthz")[0] == 200, 120, "public HTTPS readiness")

    record["status"] = "serving"
    put(ETC / "deployed.json", (json.dumps(record, indent=2) + "\n").encode(), 0o640, 0, stream_gid)
    print(json.dumps({"installed_revision": args.revision, "upgrade": upgrade, "meta": meta,
                      "public_https": True}))


if __name__ == "__main__":
    main()
