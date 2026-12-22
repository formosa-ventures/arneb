#!/bin/sh
# Check that a Linux release build runs on the oldest systems the releases
# support (glibc 2.28): run it in a container of each. The release workflow
# runs this on its native Linux builds (.github/workflows/cli.yml).
#
#   scripts/linux-compat-smoke.sh <binary>
#
# Needs Docker, and a build for this machine's CPU.
set -eu

if [ "$#" -ne 1 ]; then
    echo "usage: $0 <binary>" >&2
    exit 2
fi
binary=$1
[ -f "$binary" ] || { echo "error: no binary at $binary" >&2; exit 1; }
command -v docker >/dev/null 2>&1 || { echo "error: docker is needed" >&2; exit 1; }
binary="$(cd "$(dirname "$binary")" && pwd)/$(basename "$binary")"

# glibc 2.28, 2.31, 2.31 and 2.34.
failed=
for image in almalinux:8 debian:11 ubuntu:20.04 almalinux:9; do
    # Pull first, so that the output read below is only the build's own.
    docker pull -q "$image" >/dev/null
    if out=$(docker run --rm -v "$binary:/arneb:ro" "$image" \
        sh -c '/arneb --version && /arneb sql -c "SELECT 40 + 2 AS answer"' 2>&1) &&
        printf '%s\n' "$out" | grep -q 42; then
        echo "== $image: $(printf '%s\n' "$out" | head -n 1)"
    else
        echo "== $image: does not run"
        printf '%s\n' "$out" | sed 's/^/    /'
        failed="$failed $image"
    fi
done
if [ -n "$failed" ]; then
    echo "error: the build does not run on:$failed" >&2
    exit 1
fi
echo "ok"
