#!/bin/sh
# Smoke-test the Linux packages (.deb and .rpm) without a release: build them
# with scripts/package-linux.sh under fake tags, read their metadata, then
# install, upgrade and remove them in containers of the supported
# distributions. CI runs it with a stub binary on PRs that touch the
# packaging (.github/workflows/cli.yml); the release workflow passes each
# native Linux build, which also starts the packaged server.
#
#   scripts/linux-packages-smoke.sh [binary]
#
# Needs Docker. [binary] must be a Linux build for Docker's CPU.
set -eu

root=$(cd "$(dirname "$0")/.." && pwd)
command -v docker >/dev/null 2>&1 || { echo "error: docker is needed" >&2; exit 1; }
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT INT TERM

case "$(docker info --format '{{.Architecture}}')" in
    x86_64 | amd64)
        deb_arch=amd64
        rpm_arch=x86_64
        ;;
    aarch64 | arm64)
        deb_arch=arm64
        rpm_arch=aarch64
        ;;
    *) echo "error: unsupported Docker CPU" >&2; exit 1 ;;
esac

# Two versions, to test an upgrade. A stub prints its version; a real build
# is packaged under both tags and told apart by the package version.
binary0=${1:-}
if [ -z "$binary0" ]; then
    mode=stub
    binary0="$work/arneb-0"
    binary1="$work/arneb-1"
    printf '#!/bin/sh\necho "arneb 0.0.0-smoke"\n' >"$binary0"
    printf '#!/bin/sh\necho "arneb 0.0.1-smoke"\n' >"$binary1"
    chmod 755 "$binary0" "$binary1"
    EXPECT0="arneb 0.0.0-smoke"
    EXPECT1="arneb 0.0.1-smoke"
else
    mode=real
    [ -f "$binary0" ] || { echo "error: no binary at $binary0" >&2; exit 1; }
    binary1=$binary0
    EXPECT0="arneb "
    EXPECT1="arneb "
fi
export EXPECT0 EXPECT1

dist0="$work/dist/v0.0.0"
dist1="$work/dist/v0.0.1"
for target in x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu; do
    "$root/scripts/package-linux.sh" "$binary0" v0.0.0 "$target" "$dist0" >/dev/null
    "$root/scripts/package-linux.sh" "$binary1" v0.0.1 "$target" "$dist1" >/dev/null
done

echo "== package files"
for f in arneb_0.0.0-1_amd64.deb arneb_0.0.0-1_arm64.deb \
    arneb-0.0.0-1.x86_64.rpm arneb-0.0.0-1.aarch64.rpm; do
    [ -s "$dist0/$f" ] || { echo "error: missing $f" >&2; ls -l "$dist0" >&2; exit 1; }
    [ -s "$dist0/$f.sha256" ] || { echo "error: missing $f.sha256" >&2; exit 1; }
done
[ -s "$dist1/arneb_0.0.1-1_$deb_arch.deb" ] && [ -s "$dist1/arneb-0.0.1-1.$rpm_arch.rpm" ] || {
    echo "error: the v0.0.1 packages are missing" >&2
    exit 1
}
# "<hash>  <file>", as scripts/package-cli.sh writes for the archives: the
# release workflow joins every .sha256 file into SHA256SUMS.
cat "$dist0"/*.sha256 >"$work/SHA256SUMS"
if command -v sha256sum >/dev/null 2>&1; then
    (cd "$dist0" && sha256sum -c "$work/SHA256SUMS" >/dev/null)
else
    (cd "$dist0" && shasum -a 256 -c "$work/SHA256SUMS" >/dev/null)
fi
ls "$dist0"

# The packages must ask for the glibc that scripts/install.sh asks for.
floor=$(sed -n 's/.*release builds need glibc \([0-9][0-9.]*\) or newer.*/\1/p' "$root/scripts/install.sh" | sort -u)
case "$floor" in
    2.[0-9]*) ;;
    *) echo "error: cannot read the glibc requirement from scripts/install.sh: '$floor'" >&2; exit 1 ;;
esac

mkdir "$work/checks"
cat >"$work/checks/lib.sh" <<'CHECKS'
fail() {
    echo "FAIL: $*" >&2
    exit 1
}

unit=/usr/lib/systemd/system/arneb.service
config=/etc/arneb/arneb.toml

check_binary() { # expected start of `arneb --version`
    [ "$(command -v arneb)" = /usr/bin/arneb ] || fail "arneb is not at /usr/bin/arneb"
    out=$(arneb --version) || fail "arneb --version failed"
    case "$out" in
        "$1"*) ;;
        *) fail "unexpected --version output: $out" ;;
    esac
}

check_account() {
    entry=$(getent passwd arneb) || fail "no user arneb"
    [ "$(printf '%s\n' "$entry" | wc -l)" -eq 1 ] || fail "more than one user arneb"
    [ "$(printf '%s' "$entry" | cut -d: -f6)" = /var/lib/arneb ] || fail "home is not /var/lib/arneb: $entry"
    case "$(printf '%s' "$entry" | cut -d: -f7)" in
        */nologin | /bin/false) ;;
        *) fail "user arneb has a login shell: $entry" ;;
    esac
    [ "$(printf '%s' "$entry" | cut -d: -f3)" -lt 1000 ] || fail "arneb is not a system user: $entry"
    getent group arneb >/dev/null || fail "no group arneb"
}

check_files() {
    [ "$(stat -c '%U:%G %a' /var/lib/arneb)" = "arneb:arneb 750" ] ||
        fail "/var/lib/arneb is $(stat -c '%U:%G %a' /var/lib/arneb), want arneb:arneb 750"
    runuser -u arneb -- sh -c 'touch /var/lib/arneb/.probe && rm /var/lib/arneb/.probe' ||
        fail "arneb cannot write /var/lib/arneb"
    if runuser -u nobody -- ls /var/lib/arneb >/dev/null 2>&1; then
        fail "/var/lib/arneb is open to other users"
    fi

    # The config can hold password hashes and catalog credentials.
    [ -f "$config" ] || fail "no $config"
    [ "$(stat -c '%U:%G %a' "$config")" = "root:arneb 640" ] ||
        fail "$config is $(stat -c '%U:%G %a' "$config"), want root:arneb 640"
    runuser -u arneb -- cat "$config" >/dev/null || fail "arneb cannot read $config"
    if runuser -u nobody -- cat "$config" >/dev/null 2>&1; then
        fail "$config is readable by other users"
    fi
    grep -qx 'bind_address = "127.0.0.1"' "$config" || fail "the default config must listen on 127.0.0.1 only"
    grep -qx 'port = 5432' "$config" || fail "the default config must name the port"
    if ! grep -qx '\[state\]' "$config" || ! grep -qx 'path = "/var/lib/arneb/state.json"' "$config"; then
        fail "the default config must keep users and API tokens in /var/lib/arneb/state.json"
    fi

    [ -f "$unit" ] || fail "no $unit"
    grep -qx 'ExecStart=/usr/bin/arneb serve --config /etc/arneb/arneb.toml' "$unit" || fail "ExecStart: $(grep ExecStart "$unit")"
    grep -qx 'User=arneb' "$unit" || fail "the unit must run as user arneb"
    if grep -q '^Group=' "$unit" && ! grep -qx 'Group=arneb' "$unit"; then
        fail "the unit must run as group arneb"
    fi
    [ "$(grep -c '^Exec' "$unit")" -eq 1 ] || fail "the unit runs more than the server: $(grep '^Exec' "$unit" | tr '\n' ';')"
    grep -qx 'PrivateTmp=true' "$unit" || fail "the unit must have its own /tmp and /var/tmp"
    grep -qx 'WorkingDirectory=/var/lib/arneb' "$unit" || fail "the unit must run in /var/lib/arneb"
    grep -q '^Description=.' "$unit" || fail "the unit has no Description"
    grep -qx 'Documentation=https://arneb.io' "$unit" || fail "the unit has no Documentation"
    grep -qx 'Wants=network-online.target' "$unit" && grep -qx 'After=network-online.target' "$unit" ||
        fail "the unit must wait for the network"
    grep -qx 'Restart=on-failure' "$unit" || fail "the unit must restart on failure"
    grep -qx 'WantedBy=multi-user.target' "$unit" || fail "the unit cannot be enabled"
    nofile=$(sed -n 's/^LimitNOFILE=\([0-9][0-9]*\)$/\1/p' "$unit")
    [ -n "$nofile" ] && [ "$nofile" -ge 65536 ] || fail "LimitNOFILE must be at least 65536: '$nofile'"
    # Spill files go to TMPDIR, and /tmp is kept in memory on many systems.
    tmp=$(sed -n 's/^Environment="\{0,1\}TMPDIR=\(\/var\/[^" ]*\)"\{0,1\}$/\1/p' "$unit")
    [ -n "$tmp" ] || fail "the unit must set TMPDIR to a directory under /var"
    runuser -u arneb -- sh -c 'touch "$1/.arneb-probe" && rm "$1/.arneb-probe"' sh "$tmp" ||
        fail "arneb cannot write TMPDIR $tmp"
    # Installing must not start a server: the operator enables the service.
    [ ! -e /etc/systemd/system/multi-user.target.wants/arneb.service ] || fail "the install enabled the service"
}

start_server() { # only with a real build
    runuser -u arneb -- /usr/bin/arneb serve --config "$config" >/tmp/serve.log 2>&1 &
    pid=$!
    i=0
    until bash -c 'exec 3<>/dev/tcp/127.0.0.1/5432' 2>/dev/null; do
        i=$((i + 1))
        if [ "$i" -ge 60 ] || ! kill -0 "$pid" 2>/dev/null; then
            cat /tmp/serve.log >&2
            fail "the packaged server did not open 127.0.0.1:5432 with the default config"
        fi
        sleep 0.5
    done
    kill "$pid"
    wait "$pid" 2>/dev/null || true
}

# A stand-in for systemctl that records its calls and fails, as the real one
# does when it cannot reach systemd; /run/systemd/system says systemd runs.
# The package scripts must make the right calls and survive their failure.
record_systemctl() {
    [ ! -e /usr/bin/systemctl ] || mv /usr/bin/systemctl /usr/bin/systemctl.real
    printf '#!/bin/sh\necho "$*" >>/tmp/systemctl.log\nexit 1\n' >/usr/bin/systemctl
    chmod 755 /usr/bin/systemctl
    mkdir -p /run/systemd/system
    : >/tmp/systemctl.log
}

# What the package scripts asked systemd since the last call. An install or
# an upgrade reloads the units and never touches the service; a removal
# stops and disables it.
check_systemctl() { # install | upgrade | remove
    grep -qx 'daemon-reload' /tmp/systemctl.log || fail "$1: systemd was not asked to reload its units"
    if [ "$1" = remove ]; then
        grep -q '^stop arneb' /tmp/systemctl.log || fail "remove: the service was not stopped"
        grep -q 'disable arneb' /tmp/systemctl.log || fail "remove: the service was not disabled"
    elif grep -q 'arneb' /tmp/systemctl.log; then
        fail "$1: the package touched the service: $(grep arneb /tmp/systemctl.log | tr '\n' ';')"
    fi
    : >/tmp/systemctl.log
}

# An administrator, or a restore from a backup, left the wrong owners and
# modes: the next install or upgrade must put them back.
spoil_owners() {
    chown root:root "$config" /var/lib/arneb
    chmod 644 "$config"
    chmod 755 /var/lib/arneb
}

deb_install() {
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends "$@" >/tmp/install.log 2>&1 || {
        cat /tmp/install.log >&2
        fail "apt-get install $* failed"
    }
}
CHECKS

cat >"$work/checks/deb-meta.sh" <<'CHECKS'
set -eu
. /checks/lib.sh
floor=$1
for arch in amd64 arm64; do
    f=/d0/arneb_0.0.0-1_$arch.deb
    [ "$(dpkg-deb -f "$f" Package)" = arneb ] || fail "$f: Package"
    [ "$(dpkg-deb -f "$f" Version)" = 0.0.0-1 ] || fail "$f: Version $(dpkg-deb -f "$f" Version)"
    [ "$(dpkg-deb -f "$f" Architecture)" = "$arch" ] || fail "$f: Architecture $(dpkg-deb -f "$f" Architecture)"
    dpkg-deb -f "$f" Depends | grep -qF "libc6 (>= $floor)" || fail "$f: Depends '$(dpkg-deb -f "$f" Depends)', want libc6 (>= $floor)"
    [ -n "$(dpkg-deb -f "$f" Maintainer)" ] || fail "$f: no Maintainer"
    [ -n "$(dpkg-deb -f "$f" Description)" ] || fail "$f: no Description"
    [ "$(dpkg-deb -f "$f" Homepage)" = https://arneb.io ] || fail "$f: Homepage"
    dpkg-deb -c "$f" >/tmp/list
    grep -q '^-rwxr-xr-x root/root .* \./usr/bin/arneb$' /tmp/list || fail "$f: /usr/bin/arneb must be root's, mode 755"
    grep -q ' \./usr/lib/systemd/system/arneb\.service$' /tmp/list || fail "$f: no unit"
    grep -q ' \./etc/arneb/arneb\.toml$' /tmp/list || fail "$f: no config"
    # Regular files only where they belong (no AppleDouble or editor files).
    extra=$(grep '^-' /tmp/list | awk '{print $NF}' |
        grep -vxE '\./usr/bin/arneb|\./usr/lib/systemd/system/arneb\.service|\./etc/arneb/arneb\.toml|\./usr/share/doc/arneb/[A-Za-z0-9._-]+' || true)
    [ -z "$extra" ] || fail "$f: unexpected files: $extra"
done
echo "deb metadata ok"
CHECKS

cat >"$work/checks/rpm-meta.sh" <<'CHECKS'
set -eu
. /checks/lib.sh
floor=$1
for arch in x86_64 aarch64; do
    f=/d0/arneb-0.0.0-1.$arch.rpm
    got=$(rpm -qp --qf '%{NAME} %{VERSION} %{RELEASE} %{ARCH} %{LICENSE} %{URL}' "$f")
    [ "$got" = "arneb 0.0.0 1 $arch Apache-2.0 https://arneb.io" ] || fail "$f: $got"
    rpm -qp --requires "$f" | grep -qx "glibc >= $floor" || fail "$f: requires '$(rpm -qp --requires "$f" | tr '\n' ' ')', want glibc >= $floor"
    rpm -qpc "$f" | grep -qx /etc/arneb/arneb.toml || fail "$f: arneb.toml is not a config file"
    # c = config, n = noreplace: an upgrade that ships a new default keeps an
    # edited file and writes the new one beside it.
    rpm -qp --qf '[%{FILENAMES} %{FILEFLAGS:fflags}\n]' "$f" | grep -qx '/etc/arneb/arneb.toml cn' ||
        fail "$f: arneb.toml must be %config(noreplace)"
    [ "$(rpm -qpL "$f")" = /usr/share/licenses/arneb/LICENSE ] || fail "$f: license files '$(rpm -qpL "$f")'"
    rpm -qpl "$f" >/tmp/list
    for want in /usr/bin/arneb /usr/lib/systemd/system/arneb.service /etc/arneb/arneb.toml; do
        grep -qx "$want" /tmp/list || fail "$f: no $want"
    done
    extra=$(grep -vxE '/usr/bin/arneb|/usr/lib/systemd/system/arneb\.service|/etc/arneb(/arneb\.toml)?|/var/lib/arneb|/usr/share/licenses/arneb(/LICENSE)?' /tmp/list || true)
    [ -z "$extra" ] || fail "$f: unexpected files: $extra"
done
echo "rpm metadata ok"
CHECKS

cat >"$work/checks/deb-life.sh" <<'CHECKS'
set -eu
. /checks/lib.sh
arch=$1
mode=$2
old=/d0/arneb_0.0.0-1_$arch.deb
new=/d1/arneb_0.0.1-1_$arch.deb

record_systemctl
deb_install "$old"
check_systemctl install
[ "$(dpkg-query -W -f '${Version}' arneb)" = 0.0.0-1 ] || fail "installed version"
check_binary "$EXPECT0"
check_account
check_files
dpkg-query -W -f '${Conffiles}\n' arneb | grep -q '^ /etc/arneb/arneb\.toml ' || fail "arneb.toml is not a conffile"
[ "$mode" = stub ] || start_server

# The same package a second time.
spoil_owners
deb_install --reinstall "$old"
check_systemctl upgrade
check_account
check_files

# An upgrade keeps an edited config and the state.
echo '# edited by the smoke test' >>"$config"
runuser -u arneb -- touch /var/lib/arneb/state.json
spoil_owners
deb_install "$new"
check_systemctl upgrade
[ "$(dpkg-query -W -f '${Version}' arneb)" = 0.0.1-1 ] || fail "version after the upgrade"
check_binary "$EXPECT1"
check_account
check_files
grep -q 'edited by the smoke test' "$config" || fail "the upgrade replaced an edited config"
[ -f /var/lib/arneb/state.json ] || fail "the upgrade removed the state file"

# remove keeps the config and the state; purge drops the config only.
DEBIAN_FRONTEND=noninteractive apt-get remove -y arneb >/tmp/remove.log 2>&1 || { cat /tmp/remove.log >&2; fail "apt-get remove failed"; }
check_systemctl remove
[ ! -e /usr/bin/arneb ] && [ ! -e "$unit" ] || fail "remove left the binary or the unit"
grep -q 'edited by the smoke test' "$config" || fail "remove dropped the edited config"
[ -f /var/lib/arneb/state.json ] || fail "remove deleted the state file"
check_account
deb_install "$new"
grep -q 'edited by the smoke test' "$config" || fail "a reinstall after remove replaced the edited config"
check_files
# dpkg does not bring back a config file that the administrator deleted; the
# package must still install.
rm "$config"
deb_install --reinstall "$new"
DEBIAN_FRONTEND=noninteractive apt-get purge -y arneb >/tmp/purge.log 2>&1 || { cat /tmp/purge.log >&2; fail "apt-get purge failed"; }
[ ! -e "$config" ] || fail "purge left $config"
[ -f /var/lib/arneb/state.json ] || fail "purge deleted the state file (users and API tokens)"
echo "deb install, reinstall, upgrade, remove, purge ok"
CHECKS

cat >"$work/checks/rpm-life.sh" <<'CHECKS'
set -eu
. /checks/lib.sh
arch=$1
old=/d0/arneb-0.0.0-1.$arch.rpm
new=/d1/arneb-0.0.1-1.$arch.rpm

systemd-analyze --version >/dev/null || fail "this image has no systemd-analyze"
record_systemctl
rpm -i "$old" >/tmp/install.log 2>&1 || { cat /tmp/install.log >&2; fail "rpm -i failed"; }
check_systemctl install
[ "$(rpm -q --qf '%{VERSION}-%{RELEASE}' arneb)" = 0.0.0-1 ] || fail "installed version"
check_binary "$EXPECT0"
check_account
check_files
rpm -qc arneb | grep -qx "$config" || fail "arneb.toml is not a config file"
systemd-analyze verify "$unit" || fail "systemd-analyze rejects the unit"

# The same package a second time.
spoil_owners
rpm -i --replacepkgs "$old" >/tmp/install.log 2>&1 || { cat /tmp/install.log >&2; fail "installing the same rpm again failed"; }
check_systemctl upgrade
check_binary "$EXPECT0"
check_account
check_files

# An upgrade keeps an edited config and the state.
echo '# edited by the smoke test' >>"$config"
runuser -u arneb -- touch /var/lib/arneb/state.json
spoil_owners
rpm -U "$new" >/tmp/install.log 2>&1 || { cat /tmp/install.log >&2; fail "rpm -U failed"; }
check_systemctl upgrade
[ "$(rpm -q --qf '%{VERSION}-%{RELEASE}' arneb)" = 0.0.1-1 ] || fail "version after the upgrade"
check_binary "$EXPECT1"
check_account
check_files
grep -q 'edited by the smoke test' "$config" || fail "the upgrade replaced an edited config"
[ -f /var/lib/arneb/state.json ] || fail "the upgrade removed the state file"

# Erasing keeps the edited config (rpm renames it) and the state.
rpm -e arneb >/tmp/erase.log 2>&1 || { cat /tmp/erase.log >&2; fail "rpm -e failed"; }
check_systemctl remove
[ ! -e /usr/bin/arneb ] && [ ! -e "$unit" ] || fail "rpm -e left the binary or the unit"
grep -qs 'edited by the smoke test' "$config" "$config.rpmsave" || fail "rpm -e dropped the edited config"
check_account
[ -f /var/lib/arneb/state.json ] || fail "rpm -e deleted the state file (users and API tokens)"
echo "rpm install, reinstall, upgrade, erase ok"
CHECKS

# One install on the oldest systems the packages support.
cat >"$work/checks/install-only.sh" <<'CHECKS'
set -eu
. /checks/lib.sh
kind=$1
arch=$2
mode=$3
if [ "$kind" = deb ]; then
    deb_install "/d0/arneb_0.0.0-1_$arch.deb"
else
    rpm -i "/d0/arneb-0.0.0-1.$arch.rpm" >/tmp/install.log 2>&1 || { cat /tmp/install.log >&2; fail "rpm -i failed"; }
fi
check_binary "$EXPECT0"
check_account
check_files
[ "$mode" = stub ] || start_server
echo "install ok"
CHECKS

# A system below the glibc requirement must refuse the package, by name.
cat >"$work/checks/refused.sh" <<'CHECKS'
set -eu
. /checks/lib.sh
kind=$1
arch=$2
if [ "$kind" = deb ]; then
    if DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends "/d0/arneb_0.0.0-1_$arch.deb" >/tmp/install.log 2>&1; then
        fail "installed on a system with an older glibc"
    fi
    grep -q 'libc6' /tmp/install.log || { cat /tmp/install.log >&2; fail "the refusal does not name libc6"; }
else
    if rpm -i "/d0/arneb-0.0.0-1.$arch.rpm" >/tmp/install.log 2>&1; then
        fail "installed on a system with an older glibc"
    fi
    grep -q 'glibc' /tmp/install.log || { cat /tmp/install.log >&2; fail "the refusal does not name glibc"; }
fi
[ ! -e /usr/bin/arneb ] || fail "the refused package left /usr/bin/arneb"
echo "refused: $(grep -iE 'libc6|glibc' /tmp/install.log | head -n 1 | sed 's/^ *//')"
CHECKS

in_container() { # image, check script, arguments
    image=$1
    script=$2
    shift 2
    docker run --rm -e EXPECT0 -e EXPECT1 \
        -v "$dist0:/d0:ro" -v "$dist1:/d1:ro" -v "$work/checks:/checks:ro" \
        "$image" sh "/checks/$script" "$@"
}

echo "== metadata"
in_container debian:12 deb-meta.sh "$floor"
in_container almalinux:9 rpm-meta.sh "$floor"

echo "== .deb on Debian 12"
in_container debian:12 deb-life.sh "$deb_arch" "$mode"

echo "== .rpm on AlmaLinux 9"
in_container almalinux:9 rpm-life.sh "$rpm_arch"

echo "== the oldest supported systems"
for image in debian:11 ubuntu:20.04; do
    printf '%s: ' "$image"
    in_container "$image" install-only.sh deb "$deb_arch" "$mode"
done
printf 'almalinux:8: '
in_container almalinux:8 install-only.sh rpm "$rpm_arch" "$mode"

echo "== systems with an older glibc"
printf 'ubuntu:18.04: '
in_container ubuntu:18.04 refused.sh deb "$deb_arch"
printf 'amazonlinux:2: '
in_container amazonlinux:2 refused.sh rpm "$rpm_arch"

echo "== package-linux.sh rejects bad input"
bad="$work/bad"
if "$root/scripts/package-linux.sh" "$work/no-such-binary" v0.0.0 x86_64-unknown-linux-gnu "$bad" 2>"$work/err"; then
    echo "error: packaged a binary that does not exist" >&2
    exit 1
fi
grep -q 'error:' "$work/err" || { cat "$work/err" >&2; exit 1; }
if "$root/scripts/package-linux.sh" "$binary0" v0.0.0 aarch64-apple-darwin "$bad" 2>"$work/err"; then
    echo "error: made Linux packages for a macOS target" >&2
    exit 1
fi
grep -q 'error:' "$work/err" || { cat "$work/err" >&2; exit 1; }
if "$root/scripts/package-linux.sh" "$binary0" 0.0.0 x86_64-unknown-linux-gnu "$bad" 2>"$work/err"; then
    echo "error: accepted a tag without the leading v" >&2
    exit 1
fi
grep -q 'error:' "$work/err" || { cat "$work/err" >&2; exit 1; }
if ls "$bad"/*.deb "$bad"/*.rpm >/dev/null 2>&1; then
    echo "error: a rejected call left packages behind" >&2
    exit 1
fi

echo "ok"
