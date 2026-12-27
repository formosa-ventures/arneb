#!/bin/sh
# Create the system user and group the server runs as. This runs before the
# files are unpacked, so that dpkg and rpm can give them to that user. Removing
# the package keeps both: files the server wrote still belong to them.
set -eu

getent group arneb >/dev/null || groupadd --system arneb
getent passwd arneb >/dev/null ||
    useradd --system --gid arneb --home-dir /var/lib/arneb --no-create-home \
        --shell /usr/sbin/nologin --comment "Arneb server" arneb
