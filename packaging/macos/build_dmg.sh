#!/usr/bin/env bash
# Builds the DLM.app bundle and a distributable DMG (Phase 6 packaging).
#
# Usage: ./packaging/macos/build_dmg.sh
# Requires: cargo, Qt 6 (e.g. via brew install qt), macdeployqt on PATH.

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
VERSION="$(grep -m1 '^version' "$ROOT/Cargo.toml" | cut -d'"' -f2)"
MIN_OS="11.0"
BUILD="$ROOT/target/macos-bundle"
APP="$BUILD/DLM.app"
CONTENTS="$APP/Contents"

echo "== Building release binaries =="
(cd "$ROOT" && cargo build --release --workspace)

rm -rf "$BUILD"
mkdir -p "$CONTENTS/MacOS" "$CONTENTS/Resources"

echo "== Assembling DLM.app =="
install -m 755 "$ROOT/target/release/dlm-ui-qt"        "$CONTENTS/MacOS/"
install -m 755 "$ROOT/target/release/dlm-daemon"       "$CONTENTS/MacOS/"
install -m 755 "$ROOT/target/release/dlm-cli"          "$CONTENTS/MacOS/"
install -m 755 "$ROOT/target/release/dlm-native-host"  "$CONTENTS/MacOS/"

sed -e "s|@APP_VERSION@|$VERSION|g" -e "s|@MIN_OS_VERSION@|$MIN_OS|g" \
  "$ROOT/packaging/macos/Info.plist.in" > "$CONTENTS/Info.plist"

# App icon (generate .icns from the SVG render if available, else skip).
if command -v qlmanage >/dev/null 2>&1 && [ -f "$ROOT/apps/ui-qt/resources/icons/app.svg" ]; then
  qlmanage -t -s 512 -o "$BUILD" "$ROOT/apps/ui-qt/resources/icons/app.svg" >/dev/null 2>&1 || true
  if [ -f "$BUILD/app.svg.png" ]; then
    mkdir -p "$CONTENTS/Resources/dlm.iconset"
    for size in 16 32 64 128 256 512; do
      sips -z $size $size "$BUILD/app.svg.png" \
        --out "$CONTENTS/Resources/dlm.iconset/icon_${size}x${size}.png" >/dev/null 2>&1 || true
    done
    iconutil -c icns "$CONTENTS/Resources/dlm.iconset" -o "$CONTENTS/Resources/dlm.icns" || true
    rm -rf "$CONTENTS/Resources/dlm.iconset" "$BUILD/app.svg.png"
  fi
fi

# Launchd template for users who prefer a per-login daemon instead of
# the UI's auto-spawn.
sed "s|@DAEMON_BINARY_PATH@|$CONTENTS/MacOS/dlm-daemon|g" \
  "$ROOT/packaging/macos/com.dlm.daemon.plist.in" \
  > "$BUILD/com.dlm.daemon.plist"

echo "== Bundling Qt frameworks (macdeployqt) =="
QT_BIN="$(brew --prefix qt 2>/dev/null)/bin" || QT_BIN=""
if [ -x "$QT_BIN/macdeployqt" ]; then
  "$QT_BIN/macdeployqt" "$APP" -codesign=- 2>/dev/null || "$QT_BIN/macdeployqt" "$APP"
else
  echo "macdeployqt not found; the app may need Qt frameworks copied manually." >&2
fi

echo "== Building DMG =="
DMG="$ROOT/DLM-$VERSION.dmg"
rm -f "$DMG"
hdiutil create -volname "DLM $VERSION" -srcfolder "$BUILD" -ov -format UDZO "$DMG"

echo "== Done: $DMG =="
echo "   (register the native host manifest with: sed 's|@HOST_PATH@|$CONTENTS/MacOS/dlm-native-host|' packaging/native-messaging/com.dlm.host.firefox.json.in > ~/Library/Mozilla/NativeMessagingHosts/com.dlm.host.json)"
