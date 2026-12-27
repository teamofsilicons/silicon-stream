#!/usr/bin/env python3
"""Builds, packs and checks one Silicon Apps package of the command line `silicon-stream`.

    python3 scripts/package_cli.py --target macos-aarch64 [--output dist] [--binary READY_MADE]

Writes three files into the output folder: the package (.tar.gz), its SHA-256 and what the check saw
(.verification.json). It uploads nothing. The check runs the program from the finished package in an
empty home, without a sign-in and without any network.
"""

import argparse
import gzip
import hashlib
import io
import json
import os
import re
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
APP = "silicon-stream"
TARGETS = {
    "linux-x86_64": "x86_64-unknown-linux-gnu",
    "linux-aarch64": "aarch64-unknown-linux-gnu",
    "macos-aarch64": "aarch64-apple-darwin",
    "windows-x86_64": "x86_64-pc-windows-msvc",
}
# A program needs at least the glibc it was linked with. 2.34 is what Amazon Linux 2023 and RHEL 9 have;
# Debian 12 and Ubuntu 22.04 are newer.
NEWEST_GLIBC = (2, 34)


def version():
    """The version in Cargo.toml, which has to be the one in apps.yaml too."""
    manifest = (ROOT / "crates/stream-cli/Cargo.toml").read_text(encoding="utf-8")
    found = re.search(r'^version = "(\d+\.\d+\.\d+)"$', manifest, re.M)
    if not found:
        sys.exit("crates/stream-cli/Cargo.toml has no version of the form x.y.z")
    listed = re.search(r"^version: (\S+)$", (ROOT / "apps.yaml").read_text(encoding="utf-8"), re.M)
    if not listed or listed[1] != found[1]:
        sys.exit(f"apps.yaml and crates/stream-cli/Cargo.toml ({found[1]}) name different versions")
    return found[1]


def build(target):
    triple = TARGETS[target]
    env = os.environ.copy()
    if target.startswith("windows-"):
        # The program brings the Visual C++ runtime with it: not every computer has it.
        env["RUSTFLAGS"] = "-C target-feature=+crt-static"
    subprocess.run(
        ["cargo", "build", "--locked", "--release", "--target", triple, "-p", "silicon-stream-cli"],
        cwd=ROOT, env=env, check=True,
    )
    folder = Path(env.get("CARGO_TARGET_DIR", ROOT / "target"))
    return folder / triple / "release" / name_for(target)


def name_for(target):
    return f"{APP}.exe" if target.startswith("windows-") else APP


def pack(target, number, binary, output):
    """The same input gives the same bytes: no dates, no users."""
    name = name_for(target)
    manifest = (
        f"schema_version: 1\napp_id: {APP}\nversion: {number}\ncommand: {APP}\n"
        f"targets:\n  {target}:\n    binary: bin/{name}\n"
    )
    output.mkdir(parents=True, exist_ok=True)
    archive = output / f"{APP}-{number}-{target}.tar.gz"
    with archive.open("wb") as raw, gzip.GzipFile(fileobj=raw, mode="wb", filename="", mtime=0) as zipped:
        with tarfile.open(fileobj=zipped, mode="w", format=tarfile.USTAR_FORMAT) as tar:
            for path, data, mode in [
                ("apps.yaml", manifest.encode(), 0o644),
                (f"bin/{name}", binary.read_bytes(), 0o755),
            ]:
                entry = tarfile.TarInfo(path)
                entry.size, entry.mode = len(data), mode
                tar.addfile(entry, io.BytesIO(data))
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    # Windows would end the line differently, and `shasum -c` would not find the archive.
    line = f"{digest}  {archive.name}\n"
    archive.with_name(archive.name + ".sha256").write_text(line, encoding="utf-8", newline="\n")
    return archive, digest


def newest_glibc(program):
    """The newest glibc the program can't do without (weak names, which it can, don't count)."""
    names = subprocess.run(["objdump", "-T", str(program)], capture_output=True, text=True, check=True).stdout
    needed = [(0, 0)]
    for line in names.splitlines():
        found = re.search(r"\(?GLIBC_(\d+)\.(\d+)", line)
        if found and "*UND*" in line and not re.match(r"^[0-9a-f]+\s+w", line):
            needed.append((int(found[1]), int(found[2])))
    return max(needed)


def check(target, number, archive, digest):
    with tempfile.TemporaryDirectory(prefix="stream-package-", ignore_cleanup_errors=True) as folder:
        home = Path(folder) / "home"
        home.mkdir()
        program = Path(folder) / name_for(target)
        with tarfile.open(archive, "r:gz") as tar:
            if tar.getnames() != ["apps.yaml", f"bin/{name_for(target)}"]:
                sys.exit(f"unexpected files in the package: {tar.getnames()}")
            program.write_bytes(tar.extractfile(f"bin/{name_for(target)}").read())
        program.chmod(0o755)

        env = {k: v for k, v in os.environ.items() if not re.match(r"(SILICON|ACCOUNTS|STREAM)_", k)}
        env |= {"SILICON_HOME": str(home), "HOME": str(home), "USERPROFILE": str(home)}
        results = []

        def run(*arguments):
            done = subprocess.run(
                [str(program), *arguments], env=env, capture_output=True, text=True, encoding="utf-8", timeout=60
            )
            results.append(
                {"argv": arguments, "exit_code": done.returncode, "stdout": done.stdout, "stderr": done.stderr}
            )
            if done.returncode != 0:
                sys.exit(f"{APP} {' '.join(arguments)} ended with {done.returncode}:\n{done.stderr}\n{done.stdout}")
            return done.stdout

        def same(what, is_, should):
            if is_ != should:
                sys.exit(f"{what} is {is_!r}, but should be {should!r}")

        shown = run("--version").strip()
        same("the version", shown, f"{APP} {number}")
        same("the start of --help", "Usage: silicon-stream" in run("--help"), True)
        account = json.loads(run("accounts", "--json"))
        same("the app", account["app_id"], APP)
        same("Stream's address", account["api_url"], "https://backend.stream.teamofsilicons.com")
        same("Accounts' address", account["accounts_url"], "https://backend.accounts.teamofsilicons.com")
        status = json.loads(run("login", "status", "--json"))
        same("signed in", status["authenticated"], False)
        proof = {
            "archive": archive.name,
            "sha256": digest,
            "size": archive.stat().st_size,
            "target": target,
            "version": shown,
            "source_commit": os.environ.get("GITHUB_SHA"),
            "authenticated": status["authenticated"],
            "app_id": account["app_id"],
            "command_results": results,
        }
        if target.startswith("linux-"):
            needed = newest_glibc(program)
            proof["needs_glibc"] = "{}.{}".format(*needed)
            if needed > NEWEST_GLIBC:
                sys.exit(f"it needs glibc {proof['needs_glibc']}: older Linux systems couldn't start it")
    text = json.dumps(proof, indent=2) + "\n"
    archive.with_name(archive.name.removesuffix(".tar.gz") + ".verification.json").write_text(text, encoding="utf-8")
    print({k: v for k, v in proof.items() if k != "command_results"})


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--target", required=True, choices=TARGETS)
    parser.add_argument("--output", type=Path, default=ROOT / "dist")
    parser.add_argument("--binary", type=Path, help="a ready-made program instead of building one")
    args = parser.parse_args()
    number = version()
    binary = args.binary or build(args.target)
    archive, digest = pack(args.target, number, binary, args.output)
    check(args.target, number, archive, digest)


if __name__ == "__main__":
    main()
