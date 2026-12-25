#!/usr/bin/env bash
set -euo pipefail

BIN_SRC="${1:-$(dirname "$0")/dlm-native-host}"
DAEMON_SRC="${2:-$(dirname "$0")/dlm-daemon}"
DEST="$HOME/.local/bin"
mkdir -p "$DEST"
install -m 0755 "$BIN_SRC" "$DEST/dlm-native-host"
install -m 0755 "$DAEMON_SRC" "$DEST/dlm-daemon"
echo "Installed permanent native host & daemon to $DEST."
echo "Run: python3 scripts/register_ext_dev.py $DEST/dlm-native-host <CHROMIUM_EXT_ID>"
