#!/bin/sh
# Render the Homebrew formula for a release from its checksum files.
#
#   scripts/homebrew-formula.sh <tag> <dist-dir> > arneb.rb
#
# <dist-dir> holds the arneb-<tag>-<target>.tar.gz.sha256 files that
# scripts/package-cli.sh wrote, one for each of the four release targets.
set -eu

if [ "$#" -ne 2 ]; then
    echo "usage: $0 <tag> <dist-dir>" >&2
    exit 2
fi
tag=$1
dist=$2
version=${tag#v}
root=$(cd "$(dirname "$0")/.." && pwd)

sha() {
    file="$dist/arneb-$tag-$1.tar.gz.sha256"
    [ -f "$file" ] || { echo "error: missing $file" >&2; exit 1; }
    hash=$(cut -d ' ' -f 1 "$file")
    case "$hash" in
        *[!0-9a-f]* | "") echo "error: bad checksum in $file" >&2; exit 1 ;;
    esac
    [ "${#hash}" -eq 64 ] || { echo "error: bad checksum in $file" >&2; exit 1; }
    printf '%s' "$hash"
}

mac_arm=$(sha aarch64-apple-darwin)
mac_x86=$(sha x86_64-apple-darwin)
linux_arm=$(sha aarch64-unknown-linux-gnu)
linux_x86=$(sha x86_64-unknown-linux-gnu)

sed -e "s/@VERSION@/$version/g" \
    -e "s/@SHA256_AARCH64_APPLE_DARWIN@/$mac_arm/" \
    -e "s/@SHA256_X86_64_APPLE_DARWIN@/$mac_x86/" \
    -e "s/@SHA256_AARCH64_UNKNOWN_LINUX_GNU@/$linux_arm/" \
    -e "s/@SHA256_X86_64_UNKNOWN_LINUX_GNU@/$linux_x86/" \
    "$root/packaging/homebrew/arneb.rb.in"
