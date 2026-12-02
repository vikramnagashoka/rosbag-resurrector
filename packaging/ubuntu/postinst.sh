#!/bin/sh
# Post-install script for the .deb package.
#
# dpkg runs this as root, so it must not create anything under $HOME: that
# is root's home (or, with `sudo -E`, the user's, leaving their
# ~/.resurrector owned by root and unwritable). Resurrector creates
# ~/.resurrector itself, as the user, the first time it needs it.

set -e

echo "RosBag Resurrector installed. Run 'resurrector --help' to get started."
