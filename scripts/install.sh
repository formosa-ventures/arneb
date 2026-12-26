#!/bin/sh
# Install the arneb CLI from a GitHub release.
#
#   curl -fsSL https://github.com/formosa-ventures/arneb/releases/latest/download/install.sh | sh
#   curl -fsSL .../install.sh | sh -s -- --version v0.3.6 --dir /usr/local/bin
#
# Downloads the release archive for this OS and CPU, checks it against the
# release's .sha256 file, and puts `arneb` in ~/.local/bin (or --dir).
# Supported: macOS and Linux (glibc 2.28 or newer), on x86_64 and arm64.
#
# Options (or environment variables):
#   --version TAG   ARNEB_VERSION       release to install, e.g. v0.3.5 (default: latest)
#   --dir DIR       ARNEB_INSTALL_DIR   where to put the binary (default: ~/.local/bin)
#   ARNEB_DOWNLOAD_URL  base URL of the release assets, for mirrors and tests;
#                       assets are read from $ARNEB_DOWNLOAD_URL/<tag>/<file>
set -eu

repo="formosa-ventures/arneb"
version="${ARNEB_VERSION:-latest}"
install_dir="${ARNEB_INSTALL_DIR:-${HOME:?HOME is not set}/.local/bin}"
base_url="${ARNEB_DOWNLOAD_URL:-https://github.com/$repo/releases/download}"

say() {
    printf 'arneb-install: %s\n' "$*" >&2
}

die() {
    say "error: $*"
    exit 1
}

usage() {
    cat <<'USAGE'
Install the arneb CLI from a GitHub release.

usage: install.sh [--version TAG] [--dir DIR]

  --version TAG  release to install, e.g. v0.3.5 (default: latest; or ARNEB_VERSION)
  --dir DIR      where to put the binary (default: ~/.local/bin; or ARNEB_INSTALL_DIR)

ARNEB_DOWNLOAD_URL overrides the base URL of the release assets (mirrors, tests).
USAGE
}

while [ "$#" -gt 0 ]; do
    case "$1" in
        --version)
            [ "$#" -ge 2 ] || die "--version needs a value"
            version=$2
            shift 2
            ;;
        --version=*)
            version=${1#--version=}
            shift
            ;;
        --dir)
            [ "$#" -ge 2 ] || die "--dir needs a value"
            install_dir=$2
            shift 2
            ;;
        --dir=*)
            install_dir=${1#--dir=}
            shift
            ;;
        -h | --help)
            usage
            exit 0
            ;;
        *)
            die "unknown option '$1' (see --help)"
            ;;
    esac
done

# --- Downloader -------------------------------------------------------------

if command -v curl >/dev/null 2>&1; then
    downloader=curl
elif command -v wget >/dev/null 2>&1; then
    downloader=wget
else
    die "need curl or wget"
fi

# Plain http only when a mirror was asked for by URL.
case "$base_url" in
    http://*) protos='=https,http' ;;
    *) protos='=https' ;;
esac

# fetch URL FILE
fetch() {
    if [ "$downloader" = curl ]; then
        curl --proto "$protos" -fsSL "$1" -o "$2"
    else
        wget -q "$1" -O "$2"
    fi
}

# --- Platform ---------------------------------------------------------------

os=$(uname -s)
arch=$(uname -m)

case "$arch" in
    x86_64 | amd64) arch=x86_64 ;;
    arm64 | aarch64) arch=aarch64 ;;
    *) die "unsupported CPU '$arch' (release builds: x86_64, arm64)" ;;
esac

case "$os" in
    Darwin)
        # An x86_64 shell under Rosetta on Apple silicon: take the native build.
        if [ "$arch" = x86_64 ] &&
            [ "$(sysctl -n hw.optional.arm64 2>/dev/null || true)" = 1 ]; then
            arch=aarch64
        fi
        target="$arch-apple-darwin"
        ;;
    Linux)
        if (ldd --version 2>&1 || true) | grep -qi musl; then
            die "musl-based Linux (e.g. Alpine) is not supported by the release builds; use the container image ghcr.io/$repo or build from source"
        fi
        # The Linux builds need glibc 2.28 or newer (built in manylinux_2_28).
        glibc=$(getconf GNU_LIBC_VERSION 2>/dev/null | sed -n 's/^glibc \([0-9][0-9.]*\).*/\1/p')
        if [ -z "$glibc" ]; then
            glibc=$( (ldd --version 2>&1 || true) | head -n 1 | sed -n 's/.* \([0-9][0-9]*\.[0-9][0-9]*\)$/\1/p')
        fi
        if [ -n "$glibc" ]; then
            glibc_major=${glibc%%.*}
            glibc_minor=${glibc#*.}
            glibc_minor=${glibc_minor%%.*}
            if [ "$glibc_major" -lt 2 ] ||
                { [ "$glibc_major" -eq 2 ] && [ "$glibc_minor" -lt 28 ]; }; then
                die "glibc $glibc is too old: the release builds need glibc 2.28 or newer (RHEL 8, Debian 11, Ubuntu 20.04); use the container image ghcr.io/$repo or build from source"
            fi
        else
            say "warning: could not determine the glibc version; the release builds need glibc 2.28 or newer"
        fi
        target="$arch-unknown-linux-gnu"
        ;;
    *)
        die "unsupported OS '$os' (release builds: macOS, Linux)"
        ;;
esac

# --- Version ----------------------------------------------------------------

if [ "$version" = latest ]; then
    if [ -n "${ARNEB_DOWNLOAD_URL:-}" ]; then
        die "set ARNEB_VERSION (or --version) when ARNEB_DOWNLOAD_URL is set"
    fi
    # Follow the /releases/latest redirect to its tag (.../releases/tag/vX):
    # the web redirect, not the REST API, so no token or API rate limit.
    if [ "$downloader" = curl ]; then
        latest_url=$(curl --proto '=https' -fsSLI -o /dev/null -w '%{url_effective}' \
            "https://github.com/$repo/releases/latest") ||
            die "could not look up the latest release"
    else
        # Read the Location header without following it.
        latest_url=$(wget --max-redirect=0 -S -O /dev/null \
            "https://github.com/$repo/releases/latest" 2>&1 |
            sed -n 's/^ *[Ll]ocation: *\([^ ]*\).*/\1/p' | tr -d '\r' | tail -n 1)
    fi
    case "$latest_url" in
        */releases/tag/*) version=${latest_url##*/} ;;
        *) die "could not look up the latest release (got '$latest_url')" ;;
    esac
fi

case "$version" in
    v*) ;;
    [0-9]*) version="v$version" ;;
esac
case "$version" in
    *[!A-Za-z0-9.+-]*) die "not a release tag: '$version' (expected e.g. v0.3.5)" ;;
    v[0-9]*.[0-9]*.[0-9]*) ;;
    *) die "not a release tag: '$version' (expected e.g. v0.3.5)" ;;
esac

# --- Download and verify ----------------------------------------------------

name="arneb-$version-$target"
archive="$name.tar.gz"
url="$base_url/$version/$archive"

tmp=$(mktemp -d 2>/dev/null || mktemp -d -t arneb-install)
staged=
cleanup() {
    rm -rf "$tmp"
    [ -z "$staged" ] || rm -f "$staged"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

say "downloading $url"
if ! fetch "$url" "$tmp/$archive"; then
    # A new release is published before its build matrix finishes, so for a
    # few minutes (or for good, if a build failed) it has no archives.
    die "download failed: $url. If $version was released in the last few minutes, its builds may still be uploading: try again shortly, or pass --version with an earlier release. Otherwise check that $version has a build for $target."
fi
fetch "$url.sha256" "$tmp/$archive.sha256" || die "download failed: $url.sha256"

expected=$(cut -d ' ' -f 1 "$tmp/$archive.sha256")
if command -v sha256sum >/dev/null 2>&1; then
    actual=$(sha256sum "$tmp/$archive" | cut -d ' ' -f 1)
elif command -v shasum >/dev/null 2>&1; then
    actual=$(shasum -a 256 "$tmp/$archive" | cut -d ' ' -f 1)
elif command -v openssl >/dev/null 2>&1; then
    actual=$(openssl dgst -sha256 -r "$tmp/$archive" | cut -d ' ' -f 1)
else
    die "need sha256sum, shasum or openssl to verify the download"
fi
[ -n "$expected" ] && [ "$expected" = "$actual" ] ||
    die "checksum mismatch for $archive (expected '$expected', got '$actual')"

# --- Install ----------------------------------------------------------------

tar -xzf "$tmp/$archive" -C "$tmp"
[ -f "$tmp/$name/arneb" ] || die "archive $archive has no $name/arneb"

# Run it before installing: a binary this system cannot run (e.g. an older
# glibc the check above missed) is reported, not installed.
chmod 755 "$tmp/$name/arneb"
if ! installed_version=$("$tmp/$name/arneb" --version 2>"$tmp/version.err"); then
    cat "$tmp/version.err" >&2
    die "the $target build of $version does not run on this system; nothing was installed"
fi

mkdir -p "$install_dir" || die "cannot create $install_dir"
# Copy then rename, so a running arneb is not overwritten in place.
staged="$install_dir/.arneb.new"
cp "$tmp/$name/arneb" "$staged" || die "cannot write to $install_dir"
chmod 755 "$staged"
mv -f "$staged" "$install_dir/arneb" || die "cannot write $install_dir/arneb"
staged=

say "installed $installed_version to $install_dir/arneb"

case ":${PATH:-}:" in
    *":$install_dir:"*) ;;
    *) say "note: $install_dir is not on your PATH; add it, e.g. export PATH=\"$install_dir:\$PATH\"" ;;
esac
