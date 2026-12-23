#!/bin/sh
# Install a built .deb on this machine and start what it installed.
#
# `make -C packaging test-deb` runs it in a clean container of each release
# the README names, with dist/ubuntu at /deb. Usage: test_deb.sh VERSION
#
# `demo --full` writes a bag, checks its health and exports it, which loads
# every bundled library: `--version` alone starts without polars or duckdb.

set -eu

dpkg -i "/deb/rosbag-resurrector_$1_$(dpkg --print-architecture).deb"
resurrector --version
resurrector demo --full
echo "OK: installed and started on $(. /etc/os-release && echo "$PRETTY_NAME")"
