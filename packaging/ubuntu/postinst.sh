#!/bin/sh
# Post-install script for the .deb package.
#
# dpkg runs this as root, so it must not create anything under $HOME: that
# is root's home (or, with `sudo -E`, the user's, leaving their
# ~/.resurrector owned by root and unwritable). Resurrector creates
# ~/.resurrector itself, as the user, the first time it needs it.

set -e

# Releases up to 0.9.0 installed the command in /usr/local/bin. When one is
# upgraded, dpkg removes the command from there, and the folder with it if
# nothing else is inside. The folder belongs to the machine, so put it back.
if [ ! -d /usr/local/bin ]; then
    mkdir -p /usr/local/bin
    chmod 755 /usr/local/bin
fi

echo "RosBag Resurrector installed. Run 'resurrector --help' to get started."
