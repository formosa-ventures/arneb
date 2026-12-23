#!/bin/sh
# Let systemd forget the removed unit. The user, /var/lib/arneb (users, API
# tokens, audit log) and, with rpm, an edited config file stay.
set -eu

if [ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1; then
    systemctl daemon-reload || true
fi
