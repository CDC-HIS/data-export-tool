#!/bin/bash
set -euo pipefail

# Builds the AppDir layout for the AppImage.
# Expects to be run inside the container, in /app, after `python3 setup.py build`.

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$HERE"

VERSION="1.0"
APP_NAME="ExportTool"
APPDIR="$HERE/AppDir"
BUILD_DIR="$HERE/export_distributable"

if [ ! -d "$BUILD_DIR" ]; then
    echo "ERROR: $BUILD_DIR not found. Run 'python3 setup.py build' first." >&2
    exit 1
fi

echo "==> Cleaning previous AppDir"
rm -rf "$APPDIR"
mkdir -p "$APPDIR"

echo "==> Creating AppDir structure"
mkdir -p "$APPDIR/usr/share/icons/hicolor/256x256/apps"
mkdir -p "$APPDIR/usr/share/applications"

echo "==> Copying cx_Freeze build output into AppDir/usr/"
cp -r "$BUILD_DIR"/. "$APPDIR/usr/"

# Keep the binary at AppDir/usr/export (not usr/bin/) so cx_Freeze's
# RUNPATH=$ORIGIN/lib resolves to AppDir/usr/lib correctly.
# AppDir conventions are flexible; this matches what cx_Freeze expects.

# Bundle the icon
if [ -f "$HERE/moh.png" ]; then
    cp "$HERE/moh.png" "$APPDIR/usr/share/icons/hicolor/256x256/apps/moh.png"
    cp "$HERE/moh.png" "$APPDIR/.DirIcon"
    cp "$HERE/moh.png" "$APPDIR/moh.png"
    echo "==> Bundled icon: moh.png"
else
    echo "WARNING: moh.png not found; the AppImage will use a default icon"
fi

echo "==> Writing AppRun"
cat > "$APPDIR/AppRun" <<'EOF'
#!/bin/bash
# AppRun: entrypoint for the AppImage. Forwards all arguments to the cx_Freeze binary.
SELF=$(readlink -f "$0")
HERE=$(cd "$(dirname "$SELF")" && pwd)
export PATH="${HERE}/usr/bin:${PATH}"
export LD_LIBRARY_PATH="${HERE}/usr/lib:${LD_LIBRARY_PATH}"
export TCL_LIBRARY="${HERE}/usr/share/tcl8.6:${TCL_LIBRARY:-}"
export TK_LIBRARY="${HERE}/usr/share/tk8.6:${TK_LIBRARY:-}"
exec "${HERE}/usr/export" "$@"
EOF
chmod +x "$APPDIR/AppRun"

echo "==> Writing desktop entry"
cat > "$APPDIR/ExportTool.desktop" <<EOF
[Desktop Entry]
Type=Application
Name=ExportTool
GenericName=Data Export Tool
Comment=Data extraction Tool
Exec=AppRun %f
Icon=moh
Terminal=false
Categories=Office;Database;
StartupNotify=true
EOF
cp "$APPDIR/ExportTool.desktop" "$APPDIR/usr/share/applications/ExportTool.desktop"

echo "==> AppDir ready at $APPDIR"
