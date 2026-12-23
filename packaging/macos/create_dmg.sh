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

# Check that PyInstaller's app folder exists
BUILT="$DIST_DIR/resurrector.app"
if [ ! -x "$BUILT/Contents/MacOS/resurrector" ]; then
    echo "Error: $BUILT not found."
    echo "Build it first, on macOS: make -C packaging build-base (from the repo root)."
    exit 1
fi

APP_DIR="$DIST_DIR/${APP_NAME}.app"
rm -rf "$APP_DIR"
cp -R "$BUILT" "$APP_DIR"  # -R keeps the links between Frameworks and Resources

# The app can't run on a macOS older than any of its libraries was built for.
# pip picks those (numpy's needs macOS 14 today), so read it from the files.
MIN_MACOS="$(find "$APP_DIR/Contents/MacOS" "$APP_DIR/Contents/Frameworks" -type f -print0 \
    | { xargs -0 otool -l 2>/dev/null || true; } \
    | awk '$1 == "cmd" { cmd = $2 }
           cmd == "LC_BUILD_VERSION" && $1 == "minos" { print $2 }
           cmd == "LC_VERSION_MIN_MACOSX" && $1 == "version" { print $2 }' \
    | sort -t. -k1,1n -k2,2n | tail -n 1)"
if [ -z "$MIN_MACOS" ]; then
    echo "Error: otool found no macOS version in $APP_DIR. Install Apple's command line tools: xcode-select --install"
    exit 1
fi
echo "Needs macOS $MIN_MACOS or later"

sed -e "s/__VERSION__/${VERSION}/g" -e "s/__MIN_MACOS__/${MIN_MACOS}/g" \
    "$SCRIPT_DIR/Info.plist" > "$APP_DIR/Contents/Info.plist"

# Sign the finished bundle, because the new Info.plist broke the signature
# PyInstaller made. "-" is an ad hoc signature: no certificate, and macOS
# still asks the user to allow the app, but it isn't reported as damaged.
codesign --force --sign - "$APP_DIR"
codesign --verify --deep --strict "$APP_DIR"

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
echo "To sign it with an Apple Developer ID instead of ad hoc (optional):"
echo "  codesign --deep --force --sign 'Developer ID Application: Your Name' \"$APP_DIR\""
echo ""
echo "To notarize (optional):"
echo "  xcrun notarytool submit $DIST_DIR/${DMG_NAME}.dmg --apple-id YOUR_ID --team-id YOUR_TEAM"
