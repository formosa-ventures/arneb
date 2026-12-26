#!/bin/sh
# Package a built Linux `arneb` binary as a .deb and an .rpm plus checksums.
#
#   scripts/package-linux.sh <binary> <tag> <target> <out-dir>
#   scripts/package-linux.sh target/x86_64-unknown-linux-gnu/release/arneb \
#       v0.3.5 x86_64-unknown-linux-gnu dist
#
# Writes, for the version in the tag and the CPU of the target,
#   <out-dir>/arneb_<version>-1_<amd64|arm64>.deb
#   <out-dir>/arneb-<version>-1.<x86_64|aarch64>.rpm
# and a .sha256 file for each ("<hash>  <file>", the format `sha256sum -c`
# reads). What is in them is described in packaging/linux/nfpm.yaml;
# scripts/linux-packages-smoke.sh tests them.
#
# The packages are made by nfpm, one static binary that needs neither dpkg nor
# rpmbuild, so this runs on Linux (x86_64, arm64) and macOS (arm64). It is
# downloaded once to $ARNEB_PACKAGING_CACHE (default:
# ${TMPDIR:-/tmp}/arneb-packaging) and nothing is installed.
set -eu

# To update: take the hashes from the release's checksums.txt.
nfpm_version=2.49.2
nfpm_sha256_linux_x86_64=494554fc9105c0bcea5c5e8e6cb9b4ac155ff5b22f27501c9e9e8d8803ca1c15
nfpm_sha256_linux_arm64=c8fbda66464c76d0dff238ac6edbca5d818c14b333a10611f7dd9a492b7cefde
nfpm_sha256_darwin_arm64=fefbb37d38ab236eb467d01ae231354e87bdeca49556fab0a3799d75de1900c5

if [ "$#" -ne 4 ]; then
    echo "usage: $0 <binary> <tag> <target> <out-dir>" >&2
    exit 2
fi
binary=$1
tag=$2
target=$3
out=$4

case "$tag" in
    v[0-9]*) ;;
    *) echo "error: tag must look like v0.3.5, got '$tag'" >&2; exit 2 ;;
esac
case "$target" in
    x86_64-unknown-linux-gnu)
        deb_arch=amd64
        rpm_arch=x86_64
        ;;
    aarch64-unknown-linux-gnu)
        deb_arch=arm64
        rpm_arch=aarch64
        ;;
    *) echo "error: no Linux packages for target '$target'" >&2; exit 2 ;;
esac
[ -f "$binary" ] || { echo "error: no binary at $binary" >&2; exit 1; }

case "$(uname -s)-$(uname -m)" in
    Linux-x86_64)
        nfpm_asset="nfpm_${nfpm_version}_Linux_x86_64.tar.gz"
        nfpm_sha256=$nfpm_sha256_linux_x86_64
        ;;
    Linux-aarch64 | Linux-arm64)
        nfpm_asset="nfpm_${nfpm_version}_Linux_arm64.tar.gz"
        nfpm_sha256=$nfpm_sha256_linux_arm64
        ;;
    Darwin-arm64)
        nfpm_asset="nfpm_${nfpm_version}_Darwin_arm64.tar.gz"
        nfpm_sha256=$nfpm_sha256_darwin_arm64
        ;;
    *) echo "error: cannot make packages on $(uname -s) $(uname -m)" >&2; exit 1 ;;
esac

root=$(cd "$(dirname "$0")/.." && pwd)
version=${tag#v}
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT

sha256() { # file in the current directory
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1"
    else
        shasum -a 256 "$1"
    fi
}

verified() { # file in $stage
    [ "$(cd "$stage" && sha256 "$1" | cut -d ' ' -f 1)" = "$nfpm_sha256" ]
}

# The cache can be in a directory that others write to, so check and unpack a
# copy in $stage, on every run.
cache=${ARNEB_PACKAGING_CACHE:-${TMPDIR:-/tmp}/arneb-packaging}
if ! { cp "$cache/$nfpm_asset" "$stage/$nfpm_asset" 2>/dev/null && verified "$nfpm_asset"; }; then
    url="https://github.com/goreleaser/nfpm/releases/download/v$nfpm_version/$nfpm_asset"
    # cp kept the mode of a bad cached copy, which may be read-only.
    rm -f "$stage/$nfpm_asset"
    curl --proto '=https' --retry 3 -fsSL "$url" -o "$stage/$nfpm_asset" ||
        { echo "error: download failed: $url" >&2; exit 1; }
    verified "$nfpm_asset" || { echo "error: checksum mismatch for $url" >&2; exit 1; }
    # Copy then rename, so a run at the same time never reads half a file.
    # mktemp makes a new file: under a name that can be guessed, another user
    # could have left a link to write through. The packages do not need the
    # cache: when it cannot be written (it may belong to another user), the
    # next run downloads nfpm again.
    cache_tmp=
    if ! {
        mkdir -p "$cache" &&
            cache_tmp=$(mktemp "$cache/$nfpm_asset.XXXXXX") &&
            cp "$stage/$nfpm_asset" "$cache_tmp" &&
            chmod 644 "$cache_tmp" &&
            mv -f "$cache_tmp" "$cache/$nfpm_asset"
    } 2>/dev/null; then
        [ -z "$cache_tmp" ] || rm -f "$cache_tmp" 2>/dev/null || true
        echo "warning: cannot keep nfpm in $cache" >&2
    fi
fi
tar -xzf "$stage/$nfpm_asset" -C "$stage" nfpm

deb="arneb_$version-1_$deb_arch.deb"
rpm="arneb-$version-1.$rpm_arch.rpm"
cp "$binary" "$stage/arneb"
# nfpm names CPUs as Go and Debian do, for the .rpm too.
export BINARY="$stage/arneb" VERSION="$version" ARCH="$deb_arch"
(
    cd "$root/packaging/linux"
    "$stage/nfpm" package --packager deb --target "$stage/$deb"
    "$stage/nfpm" package --packager rpm --target "$stage/$rpm"
) >&2

# Only now touch the output directory: a failed run leaves no package there.
mkdir -p "$out"
for file in "$deb" "$rpm"; do
    (cd "$stage" && sha256 "$file" >"$file.sha256")
    mv -f "$stage/$file" "$stage/$file.sha256" "$out/"
    cat "$out/$file.sha256"
done
