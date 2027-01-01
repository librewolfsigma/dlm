#!/usr/bin/env python3
"""Registers native messaging host manifests locally for Chrome/Edge/Firefox dev testing."""
import json
import os
import pathlib
import sys

def main() -> None:
    if len(sys.argv) < 3:
        print("Usage: register_ext_dev.py <path-to-dlm-native-host> <chromium-ext-id>")
        sys.exit(1)

    host_bin = str(pathlib.Path(sys.argv[1]).resolve())
    ext_id = sys.argv[2].strip()
    home = pathlib.Path.home()

    chromium_manifest = {
        "name": "com.dlm.host",
        "description": "Seaway Native Messaging Host",
        "path": host_bin,
        "type": "stdio",
        "allowed_origins": [f"chrome-extension://{ext_id}/"],
    }
    firefox_manifest = {
        "name": "com.dlm.host",
        "description": "Seaway Native Messaging Host",
        "path": host_bin,
        "type": "stdio",
        "allowed_extensions": ["dlm-integration@example.local"],
    }

    if sys.platform == "linux":
        targets = [
            (home / ".config/google-chrome/NativeMessagingHosts/com.dlm.host.json", chromium_manifest),
            (home / ".config/chromium/NativeMessagingHosts/com.dlm.host.json", chromium_manifest),
            (home / ".mozilla/native-messaging-hosts/com.dlm.host.json", firefox_manifest),
        ]
    elif sys.platform == "darwin":
        app_sup = home / "Library/Application Support"
        targets = [
            (app_sup / "Google/Chrome/NativeMessagingHosts/com.dlm.host.json", chromium_manifest),
            (app_sup / "Mozilla/NativeMessagingHosts/com.dlm.host.json", firefox_manifest),
        ]
    else:
        print("On Windows, write registry keys under HKCU\\Software\\Google\\Chrome\\NativeMessagingHosts\\com.dlm.host (see packaging/windows/installer.iss).")
        return

    for path, body in targets:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(body, indent=2) + "\n", encoding="utf-8")
        print(f"Wrote {path}")

if __name__ == "__main__":
    main()
