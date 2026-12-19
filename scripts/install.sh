#!/bin/sh
# Install the arneb CLI from a GitHub release.
#
#   curl -fsSL https://github.com/formosa-ventures/arneb/releases/latest/download/install.sh | sh
#   curl -fsSL .../install.sh | sh -s -- --version v0.3.5 --dir /usr/local/bin
#
# Downloads the release archive for this OS and CPU, checks it against the
# release's .sha256 file, and puts `arneb` in ~/.local/bin (or --dir).
# Supported: macOS and Linux (glibc 2.35 or newer), on x86_64 and arm64.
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
    # Follow the /releases/latest redirect to its tag: no API token or rate
    # limit involved.
    if [ "$downloader" = curl ]; then
        latest_url=$(curl --proto '=https' -fsSLI -o /dev/null -w '%{url_effective}' \
            "https://github.com/$repo/releases/latest") ||
            die "could not look up the latest release"
        version=${latest_url##*/}
    else
        version=$(wget -qO- "https://api.github.com/repos/$repo/releases/latest" |
            sed -n 's/.*"tag_name": *"\([^"]*\)".*/\1/p' | head -n 1) ||
            die "could not look up the latest release"
    fi
fi

case "$version" in
    v*) ;;
    [0-9]*) version="v$version" ;;
esac
case "$version" in
    v[0-9]*.[0-9]*.[0-9]*) ;;
    *) die "not a release tag: '$version' (expected e.g. v0.3.5)" ;;
esac

# --- Download and verify ----------------------------------------------------

name="arneb-$version-$target"
archive="$name.tar.gz"
url="$base_url/$version/$archive"

tmp=$(mktemp -d 2>/dev/null || mktemp -d -t arneb-install)
trap 'rm -rf "$tmp"' EXIT INT TERM

say "downloading $url"
fetch "$url" "$tmp/$archive" ||
    die "download failed: $url (does release $version have a build for $target?)"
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

mkdir -p "$install_dir" || die "cannot create $install_dir"
# Copy then rename, so a running arneb is not overwritten in place.
cp "$tmp/$name/arneb" "$install_dir/.arneb.new"
chmod 755 "$install_dir/.arneb.new"
mv -f "$install_dir/.arneb.new" "$install_dir/arneb"

say "installed $("$install_dir/arneb" --version 2>/dev/null || echo "arneb $version") to $install_dir/arneb"

case ":${PATH:-}:" in
    *":$install_dir:"*) ;;
    *) say "note: $install_dir is not on your PATH; add it, e.g. export PATH=\"$install_dir:\$PATH\"" ;;
esac
