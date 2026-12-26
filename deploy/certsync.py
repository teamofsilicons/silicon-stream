#!/usr/bin/python3
"""Copy Caddy's newest certificate and key for the Stream host to /etc/silicon-stream/tls.

Caddy owns ACME (Let's Encrypt, ZeroSSL as its fallback issuer). stream-server reads the copies
(root:stream 0640) and reloads them within a minute when they change, so a renewal needs no
restart. Files are replaced atomically and only when their contents changed. When the server is
not running yet (first install: it waits for this certificate), it is started.
"""
import grp
import os
from pathlib import Path
import subprocess
import sys

HOST = "backend.stream.teamofsilicons.com"
STORE = Path("/var/lib/stream-caddy/.local/share/caddy/certificates")
TARGET = Path("/etc/silicon-stream/tls")


def newest(store=STORE, host=HOST):
    """The (cert, key) pair with the newest certificate across Caddy's issuer directories."""
    pairs = []
    for issuer in sorted(store.glob("*")) if store.is_dir() else []:
        cert, key = issuer / host / f"{host}.crt", issuer / host / f"{host}.key"
        if cert.is_file() and key.is_file():
            pairs.append((cert.stat().st_mtime, cert, key))
    if not pairs:
        return None
    _, cert, key = max(pairs)
    return cert, key


def replace(source_bytes, target, gid):
    if target.exists() and target.read_bytes() == source_bytes:
        return False
    temporary = target.with_name("." + target.name + ".new")
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o640)
    try:
        os.write(fd, source_bytes)
        os.fchown(fd, 0, gid)
        os.fchmod(fd, 0o640)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(temporary, target)
    return True


def main():
    found = newest()
    if found is None:
        print(f"No certificate for {HOST} in Caddy's storage yet.", file=sys.stderr)
        return 1
    cert, key = found
    cert_bytes, key_bytes = cert.read_bytes(), key.read_bytes()
    if b"BEGIN CERTIFICATE" not in cert_bytes or b"PRIVATE KEY" not in key_bytes:
        print("Caddy's files are not PEM; nothing copied.", file=sys.stderr)
        return 1
    gid = grp.getgrnam("stream").gr_gid
    TARGET.mkdir(mode=0o750, parents=True, exist_ok=True)
    os.chown(TARGET, 0, gid)
    os.chmod(TARGET, 0o750)
    # Key first: the server checks that the pair matches and keeps the old one until it does.
    changed = replace(key_bytes, TARGET / "privkey.pem", gid)
    changed = replace(cert_bytes, TARGET / "fullchain.pem", gid) or changed
    print(f"{'Updated' if changed else 'Unchanged'}: certificate from {cert.parent.parent.name}")
    if subprocess.run(["systemctl", "is-active", "--quiet", "silicon-stream"]).returncode != 0:
        subprocess.run(["systemctl", "start", "--no-block", "silicon-stream"], check=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
