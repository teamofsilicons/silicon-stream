#!/usr/bin/env python3
"""Package a Silicon Stream server release: the aarch64 Linux stream-server, checksum-pinned Caddy
and the deployment files, with build.json recording every file's SHA-256.

Build first (on this Mac, with Zig on PATH; see README.md):
    CARGO_TARGET_DIR=target/deploy cargo zigbuild --locked --release -p silicon-stream-server \
        --target aarch64-unknown-linux-gnu.2.34
Caddy comes from .dev/production/caddy_2.11.7_linux_arm64.tar.gz, checked against its pinned
SHA-256 and the upstream SHA-512 list. The revision is a hash of the
bundled files, not a Git commit. Output: .dev/production/<revision>.tar.gz and release.json.
"""
import hashlib
import io
import json
from pathlib import Path
import tarfile

ROOT = Path(__file__).resolve().parents[1]
PRODUCTION = ROOT / ".dev/production"
SERVER = ROOT / "target/deploy/aarch64-unknown-linux-gnu/release/stream-server"
CADDY = PRODUCTION / "caddy_2.11.7_linux_arm64.tar.gz"
CADDY_SHA256 = "d8fc6d179a5d283028a472a5618564f6ad8a86fed513e64f032b3b0b7cc45e42"
DEPLOY_FILES = ["install.py", "certsync.py", "Caddyfile", "stream.env",
                "systemd/silicon-stream.service", "systemd/silicon-stream-caddy.service",
                "systemd/silicon-stream-certsync.service", "systemd/silicon-stream-certsync.path",
                "systemd/silicon-stream-certsync.timer"]


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def caddy_binary():
    data = CADDY.read_bytes()
    sums = {}
    for line in (PRODUCTION / "caddy_2.11.7_checksums.txt").read_text().splitlines():
        parts = line.split()
        if len(parts) == 2:
            sums[parts[1].lstrip("*")] = parts[0]
    if sha256(data) != CADDY_SHA256 or hashlib.sha512(data).hexdigest() != sums.get(CADDY.name):
        raise SystemExit("Caddy upstream checksum mismatch")
    with tarfile.open(fileobj=io.BytesIO(data)) as archive, archive.extractfile("caddy") as binary:
        return binary.read()


def main():
    head = SERVER.read_bytes()[:20]
    if head[:4] != b"\x7fELF" or head[18:20] != b"\xb7\x00":
        raise SystemExit(f"{SERVER} is not an aarch64 ELF binary; build it first")
    files = {"bin/stream-server": (SERVER.read_bytes(), 0o755), "bin/caddy": (caddy_binary(), 0o755)}
    for name in DEPLOY_FILES:
        files[name] = ((ROOT / "deploy" / name).read_bytes(), 0o755 if name.endswith(".py") else 0o644)
    hashes = {name: sha256(data) for name, (data, _) in sorted(files.items())}
    revision = sha256(json.dumps(hashes, sort_keys=True).encode())[:32]
    manifest = json.dumps({"revision": revision, "architecture": "aarch64", "files": hashes}, indent=2) + "\n"
    files["build.json"] = (manifest.encode(), 0o644)
    PRODUCTION.mkdir(parents=True, exist_ok=True)
    output = PRODUCTION / f"{revision}.tar.gz"
    with tarfile.open(output, "w:gz") as archive:
        directories = sorted({str(Path(name).parent) for name in files if "/" in name})
        for directory in directories:
            info = tarfile.TarInfo(directory)
            info.type, info.mode, info.mtime = tarfile.DIRTYPE, 0o755, 0
            archive.addfile(info)
        for name, (data, mode) in sorted(files.items()):
            info = tarfile.TarInfo(name)
            info.size, info.mode, info.mtime = len(data), mode, 0
            archive.addfile(info, io.BytesIO(data))
    receipt = {"revision": revision, "archive": str(output), "sha256": sha256(output.read_bytes()), "files": hashes}
    (PRODUCTION / "release.json").write_text(json.dumps(receipt, indent=2) + "\n")
    print(json.dumps({key: receipt[key] for key in ["revision", "archive", "sha256"]}))


if __name__ == "__main__":
    main()
