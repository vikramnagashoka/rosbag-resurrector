#!/bin/bash
# Create an Ubuntu .deb package from the PyInstaller output.
#
# Prerequisites:
#   sudo apt install binutils ruby && sudo gem install fpm
#
# Usage:
#   bash packaging/ubuntu/build_deb.sh [version]   # default: pyproject.toml's

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
VERSION="${1:-$(sed -n 's/^version = "\(.*\)"$/\1/p' "$ROOT_DIR/pyproject.toml" | head -n 1)}"
if [ -z "$VERSION" ]; then
    echo "Error: no version in $ROOT_DIR/pyproject.toml; pass one as the first argument."
    exit 1
fi
DIST_DIR="$ROOT_DIR/dist/ubuntu"
# Debian sorts 0.10.0rc1 after 0.10.0, so apt would refuse to replace a release
# candidate with the release. A tilde sorts before the end: 0.10.0~rc1.
DEB_VERSION="$(printf '%s' "$VERSION" | sed -E 's/([0-9])[.-]?(a|b|rc|dev)([0-9])/\1~\2\3/')"

echo "=== Building Ubuntu DEB: rosbag-resurrector_${VERSION} ==="

# Check that PyInstaller's folder exists
BUILT="$DIST_DIR/resurrector"
if [ ! -x "$BUILT/resurrector" ]; then
    echo "Error: $BUILT/resurrector not found."
    echo "Build it first, on Linux: make -C packaging build-base (from the repo root)."
    exit 1
fi

# The program and its libraries go to /usr/lib, linked from /usr/bin: Debian
# packages must not install files under /usr/local (Policy 9.1.2). Releases up
# to 0.9.0 used /usr/local/bin; dpkg removes that file when this package
# upgrades one of them, because the new version no longer ships it (Policy
# 6.6). postinst.sh keeps the folder.
STAGING="$DIST_DIR/deb-staging"
rm -rf "$STAGING"
mkdir -p "$STAGING/usr/bin" "$STAGING/usr/lib"
cp -R "$BUILT" "$STAGING/usr/lib/rosbag-resurrector"
ln -s ../lib/rosbag-resurrector/resurrector "$STAGING/usr/bin/resurrector"
chmod -R a+rX "$STAGING"  # every user runs it, whatever this shell's umask is

# PyInstaller builds for the machine it runs on, so the package is for that
# machine's architecture and for its glibc or newer.
ARCH="$(dpkg --print-architecture)"
LIBC="$(python3 "$SCRIPT_DIR/libc_needed.py" "$BUILT")"
echo "Architecture: $ARCH, needs glibc $LIBC or newer"

DEB="$DIST_DIR/rosbag-resurrector_${VERSION}_${ARCH}.deb"
# fpm refuses to overwrite its output, so a rebuild would stop here.
rm -f "$DEB"

# Build .deb with fpm
fpm \
    -s dir \
    -t deb \
    -n rosbag-resurrector \
    -v "$DEB_VERSION" \
    --description "RosBag Resurrector — pandas-like analysis for robotics bag files. Includes health checks, multi-stream sync, export, and a WebSocket bridge that plays recordings. The optional extras (frame search, pictures and videos, LeRobot, Zarr) and the live bridge need the pip install." \
    --url "https://github.com/vikramnagashoka/rosbag-resurrector" \
    --maintainer "RosBag Resurrector Contributors" \
    --license "MIT" \
    --architecture "$ARCH" \
    --depends "libc6 >= $LIBC" \
    --after-install "$SCRIPT_DIR/postinst.sh" \
    --category "science" \
    -p "$DEB" \
    -C "$STAGING" \
    .

echo "=== DEB created: $DEB ==="
echo ""
echo "Install with:"
echo "  sudo dpkg -i $DEB"
echo ""
echo "It installs the command at /usr/bin/resurrector. Test with:"
echo "  resurrector doctor"
