#!/usr/bin/env python3
"""Verifies version parity across [workspace.package], CMake, MV3 extension, and Inno Setup."""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent

cargo_txt = (ROOT / "Cargo.toml").read_text(encoding="utf-8")
sec = re.search(r"(?ms)^\[workspace\.package\]\s*(.*?)(?=^\[|\Z)", cargo_txt)
if not sec:
    print("ERROR: [workspace.package] missing in Cargo.toml", file=sys.stderr)
    sys.exit(1)
cm = re.search(r'(?m)^version\s*=\s*"([^"]+)"', sec.group(1))
if not cm:
    print("ERROR: version missing in [workspace.package]", file=sys.stderr)
    sys.exit(1)

found: dict[str, str] = {"Cargo.toml": cm.group(1)}
OTHER = [
    ("apps/ui-qt/CMakeLists.txt", r"project\([^)]*VERSION\s+([0-9]+\.[0-9]+\.[0-9]+)"),
    ("extension/package.json", r'"version"\s*:\s*"([^"]+)"'),
    ("extension/manifest.chromium.json", r'"version"\s*:\s*"([^"]+)"'),
    ("extension/manifest.firefox.json", r'"version"\s*:\s*"([^"]+)"'),
    ("packaging/windows/installer.iss", r'#define\s+MyAppVersion\s+"([^"]+)"'),
]

for rel, pat in OTHER:
    txt = (ROOT / rel).read_text(encoding="utf-8")
    m = re.search(pat, txt)
    if not m:
        print(f"ERROR: version not found in {rel}", file=sys.stderr)
        sys.exit(1)
    found[rel] = m.group(1)

if len(set(found.values())) != 1:
    print("ERROR: version mismatch:", file=sys.stderr)
    for k, v in found.items():
        print(f"  {k}: {v}", file=sys.stderr)
    sys.exit(1)

print(f"OK: all manifests aligned at v{found['Cargo.toml']}")
