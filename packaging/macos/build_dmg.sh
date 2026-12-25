#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
VERSION="${1:-0.1.0}"
APP="$ROOT/dist/Seaway.app"
rm -rf "$APP"
mkdir -p "$APP/Contents/MacOS" "$APP/Contents/Resources"

cp "$ROOT/apps/ui-qt/build-qt/dlm-ui-qt.app/Contents/MacOS/dlm-ui-qt" "$APP/Contents/MacOS/"
for bin in dlm-daemon dlm-native-host dlm-cli; do
    install -m 0755 "$ROOT/target/release/$bin" "$APP/Contents/MacOS/$bin"
done
sed "s/@VERSION@/$VERSION/g" "$ROOT/packaging/macos/Info.plist.in" > "$APP/Contents/Info.plist"
if [[ -f "$ROOT/packaging/icons/seaway.icns" ]]; then
    cp "$ROOT/packaging/icons/seaway.icns" "$APP/Contents/Resources/seaway.icns"
fi

macdeployqt "$APP"

# Zero-budget Apple Silicon requirement: ad-hoc sign nested binaries then outer bundle.
# (Replace `-` with a Developer ID identity + `xcrun notarytool` if ever funded.)
for bin in dlm-daemon dlm-native-host dlm-cli dlm-ui-qt; do
    codesign --force --sign - "$APP/Contents/MacOS/$bin"
done
codesign --force --deep --sign - "$APP"

hdiutil create -volname "Seaway" -srcfolder "$APP" -ov -format UDZO "$ROOT/dist/Seaway-$VERSION.dmg"
