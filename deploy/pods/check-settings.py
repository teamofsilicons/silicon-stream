#!/usr/bin/env python3
"""Compares the server's own list of settings with .env.example.

    stream-server serve --help | deploy/pods/check-settings.py

Every setting has to be in the file, and a line that shows the server's own value has to be right.
"""

import pathlib
import re
import sys

example = pathlib.Path(__file__).resolve().parents[2] / ".env.example"
shown = {m[2]: (m[1], m[3]) for m in re.finditer(r"^(# )?([A-Z][A-Z_]+)=(.*)$", example.read_text(), re.M)}
settings = re.findall(r"\[env: (\w+)(?:=[^\]]*)?\](?:\s*\[default: ([^\]]*)\])?", sys.stdin.read())
if len(settings) < 20:
    sys.exit(f"only {len(settings)} settings on stdin: is this the output of `stream-server serve --help`?")

wrong = []
for name, default in settings:
    if name not in shown:
        wrong.append(f"{name} is missing")
        continue
    own, value = shown[name]
    if own and default and value != default:
        wrong.append(f"{name}: the server uses {default}, the file says {value}")
if wrong:
    sys.exit(".env.example is not right:\n  " + "\n  ".join(wrong))
print(f".env.example has all {len(settings)} settings")
