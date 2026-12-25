#!/usr/bin/env python3
"""Fails CI if any translation file drifts from en.json keys or placeholders."""
import json
import pathlib
import re
import sys

HERE = pathlib.Path(__file__).parent
PH_RE = re.compile(r"\{[a-z_]+\}")

base = json.loads((HERE / "en.json").read_text(encoding="utf-8"))
base_keys = set(base.keys())
errors: list[str] = []

for path in sorted(HERE.glob("*.json")):
    if path.name == "en.json":
        continue
    data = json.loads(path.read_text(encoding="utf-8"))
    keys = set(data.keys())
    missing = sorted(base_keys - keys)
    extra = sorted(keys - base_keys)
    if missing:
        errors.append(f"{path.name}: missing keys: {missing}")
    if extra:
        errors.append(f"{path.name}: extra keys: {extra}")
    for k in sorted(base_keys & keys):
        bp = set(PH_RE.findall(base[k]))
        dp = set(PH_RE.findall(data[k]))
        if bp != dp:
            errors.append(f"{path.name} [{k}]: placeholders {dp} != {bp}")

if errors:
    for e in errors:
        print(e, file=sys.stderr)
    sys.exit(1)

print(f"OK: {len(base_keys)} keys verified across all locale files.")
