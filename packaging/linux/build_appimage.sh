#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
APPDIR="$ROOT/dist/Seaway.AppDir"
rm -rf "$APPDIR"
mkdir -p "$APPDIR/usr/bin" "$APPDIR/usr/share/applications" "$APPDIR/usr/share/icons/hicolor/256x256/apps"

for bin in dlm-daemon dlm-native-host dlm-cli; do
    install -m 0755 "$ROOT/target/release/$bin" "$APPDIR/usr/bin/$bin"
done
install -m 0755 "$ROOT/apps/ui-qt/build-qt/dlm-ui-qt" "$APPDIR/usr/bin/dlm-ui-qt"
install -m 0755 "$ROOT/packaging/linux/install_native_host.sh" "$APPDIR/usr/bin/dlm-install-native-host"
install -m 0644 "$ROOT/packaging/linux/seaway.desktop" "$APPDIR/usr/share/applications/seaway.desktop"
if [[ -f "$ROOT/packaging/icons/seaway-256.png" ]]; then
    install -m 0644 "$ROOT/packaging/icons/seaway-256.png" "$APPDIR/usr/share/icons/hicolor/256x256/apps/seaway.png"
fi

linuxdeploy --appdir "$APPDIR" --plugin qt --output appimage \
    --executable "$APPDIR/usr/bin/dlm-ui-qt" \
    --desktop-file "$APPDIR/usr/share/applications/seaway.desktop"
