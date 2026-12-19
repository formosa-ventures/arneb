#!/bin/sh
# Package a built `arneb` binary as a release archive plus its checksum.
#
#   scripts/package-cli.sh <binary> <tag> <target> <out-dir>
#   scripts/package-cli.sh target/x86_64-unknown-linux-gnu/release/arneb \
#       v0.3.5 x86_64-unknown-linux-gnu dist
#
# Writes <out-dir>/arneb-<tag>-<target>.tar.gz, which holds one directory,
# arneb-<tag>-<target>/, with the `arneb` binary and README.md, and
# <out-dir>/arneb-<tag>-<target>.tar.gz.sha256 ("<hash>  <file>", the
# format `sha256sum -c` reads). The names are what scripts/install.sh, the
# Homebrew formula and [package.metadata.binstall] in crates/server/Cargo.toml
# expect: change them together.
set -eu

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
[ -f "$binary" ] || { echo "error: no binary at $binary" >&2; exit 1; }

root=$(cd "$(dirname "$0")/.." && pwd)
name="arneb-$tag-$target"
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT

mkdir -p "$stage/$name" "$out"
cp "$binary" "$stage/$name/arneb"
chmod 755 "$stage/$name/arneb"
cp "$root/README.md" "$stage/$name/README.md"

out=$(cd "$out" && pwd)
# Fixed owner and no extended attributes (macOS bsdtar would add
# ._* AppleDouble files otherwise).
COPYFILE_DISABLE=1 tar -C "$stage" -czf "$out/$name.tar.gz" "$name"

if command -v sha256sum >/dev/null 2>&1; then
    (cd "$out" && sha256sum "$name.tar.gz" >"$name.tar.gz.sha256")
else
    (cd "$out" && shasum -a 256 "$name.tar.gz" >"$name.tar.gz.sha256")
fi
cat "$out/$name.tar.gz.sha256"
