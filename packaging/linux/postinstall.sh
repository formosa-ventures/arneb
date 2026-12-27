#!/bin/sh
# Runs after every install and upgrade. dpkg and rpm leave a config file that
# was edited as it is, and dpkg does the same with a directory that exists, so
# set the owners and modes here each time.
set -eu

mkdir -p /var/lib/arneb
chown arneb:arneb /var/lib/arneb
chmod 750 /var/lib/arneb

# dpkg does not bring back a config file that the administrator deleted.
config=/etc/arneb/arneb.toml
if [ -e "$config" ]; then
    chown root:arneb "$config"
    chmod 640 "$config"
fi

# Containers and chroots have no running systemd; a failure to reach it must
# not fail the installation either. Starting, enabling or restarting the
# service is up to the administrator.
if [ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1; then
    systemctl daemon-reload || true
fi
