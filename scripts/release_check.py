#!/usr/bin/env python3
"""DLM Phase 6 release gate runner.

Executes every fast automated gate in order, prints a PASS/FAIL table with
durations, and exits non-zero on the first semantic failure (all gates still
run so the report is complete).

Usage:
    python3 scripts/release_check.py            # all gates
    python3 scripts/release_check.py --fast     # skip release build + tests
"""

import argparse
import os
import pathlib
import shutil
import subprocess
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
LOCALES = ROOT / "locales"

# Files whose presence is mandatory for a v0.1.0 release.
REQUIRED_FILES = [
    "LICENSE",
    "README.md",
    "CONTRIBUTING.md",
    "THIRD_PARTY_NOTICES.md",
    ".github/FUNDING.yml",
    ".github/workflows/ci.yml",
    ".github/workflows/security.yml",
    ".github/workflows/release.yml",
    "packaging/windows/installer.iss",
    "packaging/windows/sign.ps1",
    "packaging/linux/build_appimage",
    "packaging/linux/install_native_host.sh",
    "packaging/macos/Info.plist.in",
    "packaging/macos/build_dmg.sh",
    "scripts/generate_icons.py",
    "scripts/release_check.py",
    "tests/integration/tests/ipc_security.rs",
    "tests/integration/tests/host_limits.rs",
    "tests/integration/tests/bench_local.rs",
    "tests/e2e/final_qa_matrix.md",
]


def run(name: str, cmd: list[str], cwd: pathlib.Path | None = None) -> tuple[bool, float]:
    # Windows spawns .cmd shims (npm) via the shell; a bare list-form spawn
    # raises WinError 2 there.
    if os.name == "nt" and cmd and cmd[0] == "npm":
        cmd = [cmd[0] + ".cmd", *cmd[1:]]
    print(f"\n--- {name}: {' '.join(cmd)}")
    started = time.time()
    proc = subprocess.run(cmd, cwd=cwd or ROOT)
    return proc.returncode == 0, time.time() - started


def check_required_files() -> tuple[bool, float]:
    started = time.time()
    missing = [rel for rel in REQUIRED_FILES if not (ROOT / rel).is_file()]
    if missing:
        for rel in missing:
            print(f"MISSING: {rel}")
        return False, time.time() - started
    print(f"OK: all {len(REQUIRED_FILES)} release files present")
    return True, time.time() - started


def main() -> int:
    parser = argparse.ArgumentParser(description="DLM release gate runner")
    parser.add_argument("--fast", action="store_true", help="skip release build and workspace tests")
    args = parser.parse_args()

    cargo = shutil.which("cargo") or "cargo"
    python = sys.executable

    # (name, argv, cwd) — cwd `None` means the repo root.
    gates: list[tuple[str, list[str], pathlib.Path | None]] = [
        ("release files", ["__builtin__", "files"], None),
        ("locales", [python, str(LOCALES / "check_keys.py")], None),
        ("fmt", [cargo, "fmt", "--all", "--", "--check"], None),
        ("clippy", [cargo, "clippy", "--workspace", "--all-targets", "--", "-D", "warnings"], None),
    ]
    if not args.fast:
        gates.append(("tests", [cargo, "test", "--workspace"], None))
    gates.append(("deny", [cargo, "deny", "check"], None))
    if not args.fast:
        gates.append(("build-release", [cargo, "build", "--release", "--workspace"], None))
    gates.append(("extension", ["npm", "run", "build:all"], ROOT / "extension"))
    if (ROOT / "apps/ui-qt/build-qt/Makefile").is_file():
        gates.append(("qt-ui", ["cmake", "--build", "apps/ui-qt/build-qt"], None))
    else:
        # Ninja is a single-config generator: the exe lands at
        # build-qt/dlm-ui-qt(.exe) which the release packaging step copies.
        # It is preinstalled on GitHub runners (brew/apt/choco) and locally.
        gates.append(
            ("qt-ui", ["cmake", "-S", "apps/ui-qt", "-B", "apps/ui-qt/build-qt", "-G", "Ninja", "-DCMAKE_BUILD_TYPE=Release"], None)
        )

    results: list[tuple[str, bool, float]] = []
    built_qt = False
    for name, cmd, cwd in gates:
        if cmd[0] == "__builtin__":
            ok, dur = check_required_files()
            results.append((name, ok, dur))
            continue
        if name == "qt-ui" and not built_qt:
            if cmd[0] == "cmake" and cmd[1] == "-S":
                configure = subprocess.run(cmd, cwd=cwd)
                if configure.returncode != 0:
                    results.append((name, False, 0.0))
                    continue
                cmd = ["cmake", "--build", "apps/ui-qt/build-qt"]
            built_qt = True
        ok, dur = run(name, cmd, cwd)
        results.append((name, ok, dur))

    print("\n=== RELEASE GATE SUMMARY ===")
    all_ok = True
    for name, ok, dur in results:
        status = "PASS" if ok else "FAIL"
        all_ok = all_ok and ok
        print(f"  [{status}] {name:<14} {dur:6.1f}s")
    print("RESULT:", "ALL GATES GREEN" if all_ok else "GATES FAILED")
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
