#!/bin/sh
# Stop and disable the service when the package is removed, not when it is
# upgraded. dpkg passes "remove" or "upgrade"; rpm passes how many versions of
# the package stay installed: 0 or 1.
set -eu

case "${1:-}" in
    remove | 0) ;;
    *) exit 0 ;;
esac

# As in postinstall.sh, systemd may be absent or out of reach. Disabling only
# removes links, which works without a running systemd as well.
if command -v systemctl >/dev/null 2>&1; then
    if [ -d /run/systemd/system ]; then
        systemctl stop arneb.service || true
    fi
    systemctl --no-reload disable arneb.service || true
fi
