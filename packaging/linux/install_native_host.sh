#!/usr/bin/env bash
# Registers the DLM native-messaging host for the current user (Phase 6 packaging).
#
#   ./packaging/linux/install_native_host.sh [--firefox | --chromium | --all] [--host PATH]
#
# - Copies the host manifests to ~/.config/<browser>/native-messaging-hosts/
# - Rewrites @HOST_PATH@ to the installed dlm-native-host location
# - Default host path: ~/.local/bin/dlm-native-host

set -euo pipefail

HOST_BIN="$HOME/.local/bin/dlm-native-host"
TARGET="all"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"

while [ $# -gt 0 ]; do
  case "$1" in
    --firefox)  TARGET="firefox" ;;
    --chromium) TARGET="chromium" ;;
    --all)      TARGET="all" ;;
    --host)     HOST_BIN="$2"; shift ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
  shift
done

if [ ! -x "$HOST_BIN" ]; then
  echo "note: $HOST_BIN is not executable yet (install dlm-native-host first)"
fi

install_native() {
  local browser="$1"
  local manifest_in="$ROOT/packaging/native-messaging/com.dlm.host.$browser.json.in"
  local out_dir
  local out_file

  case "$browser" in
    chromium)
      out_dir="$HOME/.config/chromium/NativeMessagingHosts"
      [ -d "$HOME/.config/google-chrome" ] && out_dir="$HOME/.config/google-chrome/NativeMessagingHosts"
      ;;
    firefox)
      out_dir="$HOME/.mozilla/native-messaging-hosts"
      ;;
  esac

  mkdir -p "$out_dir"
  out_file="$out_dir/com.dlm.host.json"
  sed "s|@HOST_PATH@|$HOST_BIN|g" "$manifest_in" > "$out_file"
  chmod 600 "$out_file"
  echo "registered: $browser -> $out_file (host: $HOST_BIN)"
}

case "$TARGET" in
  chromium) install_native chromium ;;
  firefox)  install_native firefox ;;
  all)      install_native chromium; install_native firefox ;;
esac

echo "done. Load the DLM browser extension and it will reach the daemon via the native host."
