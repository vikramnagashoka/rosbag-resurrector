#!/bin/bash
# Create a macOS DMG from the PyInstaller output.
#
# Prerequisites:
#   brew install create-dmg
#
# Usage:
#   bash packaging/macos/create_dmg.sh [version]   # default: pyproject.toml's

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
VERSION="${1:-$(sed -n 's/^version = "\(.*\)"$/\1/p' "$ROOT_DIR/pyproject.toml" | head -n 1)}"
if [ -z "$VERSION" ]; then
    echo "Error: no version in $ROOT_DIR/pyproject.toml; pass one as the first argument."
    exit 1
fi
DIST_DIR="$ROOT_DIR/dist/macos"
DMG_NAME="RosBag-Resurrector-v${VERSION}-macos"
# No version in the app's name: replacing the app with a newer one keeps the
# /usr/local/bin/resurrector link the app's "Install Command" made working.
APP_NAME="RosBag Resurrector"

echo "=== Building macOS DMG: ${DMG_NAME} ==="

# Check that the binary exists
if [ ! -f "$DIST_DIR/resurrector" ]; then
    echo "Error: $DIST_DIR/resurrector not found."
    echo "Build it first, on macOS: make -C packaging build-base (from the repo root)."
    exit 1
fi

# Create a temporary .app bundle structure
APP_DIR="$DIST_DIR/${APP_NAME}.app"
mkdir -p "$APP_DIR/Contents/MacOS"
mkdir -p "$APP_DIR/Contents/Resources"

# Copy binary
cp "$DIST_DIR/resurrector" "$APP_DIR/Contents/MacOS/resurrector"
chmod +x "$APP_DIR/Contents/MacOS/resurrector"

# Copy Info.plist
cp "$SCRIPT_DIR/Info.plist" "$APP_DIR/Contents/Info.plist"
# Replace version placeholder
sed -i '' "s/__VERSION__/${VERSION}/g" "$APP_DIR/Contents/Info.plist" 2>/dev/null || \
    sed -i "s/__VERSION__/${VERSION}/g" "$APP_DIR/Contents/Info.plist"

# Create DMG. create-dmg refuses to overwrite its output, so a rebuild
# would stop here.
rm -f "$DIST_DIR/${DMG_NAME}.dmg"
if command -v create-dmg &>/dev/null; then
    create-dmg \
        --volname "RosBag Resurrector" \
        --window-size 600 400 \
        --icon "${APP_NAME}.app" 150 200 \
        --app-drop-link 450 200 \
        --no-internet-enable \
        "$DIST_DIR/${DMG_NAME}.dmg" \
        "$APP_DIR"
else
    # Fallback: use hdiutil directly
    echo "create-dmg not found, using hdiutil..."
    hdiutil create -volname "RosBag Resurrector" \
        -srcfolder "$APP_DIR" \
        -ov -format UDZO \
        "$DIST_DIR/${DMG_NAME}.dmg"
fi

echo "=== DMG created: $DIST_DIR/${DMG_NAME}.dmg ==="
echo ""
echo "To code-sign (optional, requires Apple Developer ID):"
echo "  codesign --deep --force --sign 'Developer ID Application: Your Name' \"$APP_DIR\""
echo ""
echo "To notarize (optional):"
echo "  xcrun notarytool submit $DIST_DIR/${DMG_NAME}.dmg --apple-id YOUR_ID --team-id YOUR_TEAM"
