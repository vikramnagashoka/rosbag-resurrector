#!/bin/bash
# Build the release .deb inside a clean Ubuntu container.
#
# `make -C packaging ubuntu-release` starts it, with the checkout at /src
# (read-only) and dist/ubuntu at /out. Usage: build_in_container.sh VERSION
#
# uv brings Python 3.12: Ubuntu 22.04's own is 3.10, and the one GitHub's
# setup-python caches is built for the runner's newer glibc.

set -euo pipefail

VERSION="$1"
export DEBIAN_FRONTEND=noninteractive

apt-get update -q
apt-get install -y -q --no-install-recommends binutils ca-certificates make python3-pip ruby

mkdir /build
tar -C /src --exclude=./.git --exclude=./dist --exclude=node_modules -cf - . | tar -C /build -xf -

python3 -m pip install -q uv
uv venv --managed-python --python 3.12 /venv
# shellcheck disable=SC1091
. /venv/bin/activate
uv pip install -e /build pyinstaller
gem install --no-document fpm

make -C /build/packaging ubuntu VERSION="$VERSION"

rm -rf /out/resurrector
cp -R /build/dist/ubuntu/resurrector /build/dist/ubuntu/*.deb /out/
# Root owns them otherwise, and the next build on the host couldn't replace them.
chown -R --reference=/src /out/resurrector /out/*.deb
