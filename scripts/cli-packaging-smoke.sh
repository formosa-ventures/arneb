#!/bin/sh
# Smoke-test the CLI release packaging without a release: package a binary
# for all four release targets under a fake tag, render the Homebrew formula,
# serve the archives over local HTTP and install from them with
# scripts/install.sh. CI runs it with a stub binary on PRs that touch the
# packaging (.github/workflows/cli.yml); pass a real build to test that.
#
#   scripts/cli-packaging-smoke.sh [binary]
set -eu

root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
server_pid=
cleanup() {
    [ -z "$server_pid" ] || kill "$server_pid" 2>/dev/null || true
    rm -rf "$work"
}
trap cleanup EXIT INT TERM

binary=${1:-}
if [ -z "$binary" ]; then
    binary="$work/arneb-stub"
    printf '#!/bin/sh\necho "arneb 0.0.0-smoke"\n' >"$binary"
    chmod 755 "$binary"
    expect="arneb 0.0.0-smoke"
else
    expect="arneb "
fi

tag=v0.0.0
dist="$work/dist/$tag"
for target in x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu \
    x86_64-apple-darwin aarch64-apple-darwin; do
    "$root/scripts/package-cli.sh" "$binary" "$tag" "$target" "$dist" >/dev/null
done

echo "== archive layout"
tar -tzf "$dist/arneb-$tag-x86_64-unknown-linux-gnu.tar.gz"

echo "== Homebrew formula"
"$root/scripts/homebrew-formula.sh" "$tag" "$dist" >"$work/arneb.rb"
if grep -n '@[A-Z0-9_]*@' "$work/arneb.rb"; then
    echo "error: unrendered placeholders in the formula" >&2
    exit 1
fi
if command -v ruby >/dev/null 2>&1; then
    ruby -c "$work/arneb.rb"
fi

echo "== cargo binstall metadata matches the archive names"
grep -q 'pkg-url = "{ repo }/releases/download/v{ version }/arneb-v{ version }-{ target }{ archive-suffix }"' \
    "$root/crates/server/Cargo.toml" || {
    echo "error: [package.metadata.binstall] pkg-url does not match package-cli.sh" >&2
    exit 1
}
grep -q 'bin-dir = "arneb-v{ version }-{ target }/{ bin }{ binary-ext }"' \
    "$root/crates/server/Cargo.toml" || {
    echo "error: [package.metadata.binstall] bin-dir does not match package-cli.sh" >&2
    exit 1
}

echo "== install.sh from a local HTTP server"
port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
python3 -m http.server "$port" --bind 127.0.0.1 --directory "$work/dist" >/dev/null 2>&1 &
server_pid=$!
i=0
until curl -fs "http://127.0.0.1:$port/" >/dev/null 2>&1; do
    i=$((i + 1))
    [ "$i" -lt 50 ] || { echo "error: HTTP server did not start" >&2; exit 1; }
    sleep 0.1
done

ARNEB_DOWNLOAD_URL="http://127.0.0.1:$port" sh "$root/scripts/install.sh" \
    --version "${tag#v}" --dir "$work/bin"
out=$("$work/bin/arneb" --version)
case "$out" in
    "$expect"*) echo "installed: $out" ;;
    *) echo "error: unexpected --version output: $out" >&2; exit 1 ;;
esac

echo "== install.sh rejects a corrupted archive"
archive="$dist/arneb-$tag-x86_64-unknown-linux-gnu.tar.gz"
mac_archive="$dist/arneb-$tag-aarch64-apple-darwin.tar.gz"
for a in "$archive" "$mac_archive" "$dist/arneb-$tag-x86_64-apple-darwin.tar.gz" \
    "$dist/arneb-$tag-aarch64-unknown-linux-gnu.tar.gz"; do
    printf 'junk' >>"$a"
done
if ARNEB_DOWNLOAD_URL="http://127.0.0.1:$port" sh "$root/scripts/install.sh" \
    --version "$tag" --dir "$work/bin2" 2>"$work/err"; then
    echo "error: install.sh accepted a corrupted archive" >&2
    exit 1
fi
grep -q 'checksum mismatch' "$work/err" || {
    cat "$work/err" >&2
    exit 1
}
[ ! -e "$work/bin2/arneb" ] || { echo "error: corrupted binary installed" >&2; exit 1; }

echo "== install.sh refuses a binary that does not run here"
broken="$work/arneb-broken"
printf '#!/bin/sh\necho "arneb-broken: needs a newer libc" >&2\nexit 1\n' >"$broken"
chmod 755 "$broken"
for target in x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu \
    x86_64-apple-darwin aarch64-apple-darwin; do
    "$root/scripts/package-cli.sh" "$broken" v0.0.1 "$target" "$work/dist/v0.0.1" >/dev/null
done
if ARNEB_DOWNLOAD_URL="http://127.0.0.1:$port" sh "$root/scripts/install.sh" \
    --version v0.0.1 --dir "$work/bin3" 2>"$work/err"; then
    echo "error: install.sh installed a binary that does not run" >&2
    exit 1
fi
if ! grep -q 'needs a newer libc' "$work/err" || ! grep -q 'nothing was installed' "$work/err"; then
    cat "$work/err" >&2
    exit 1
fi
if [ -e "$work/bin3/arneb" ] || [ -e "$work/bin3/.arneb.new" ]; then
    echo "error: a binary that does not run was installed" >&2
    exit 1
fi

echo "== install.sh explains a release without builds"
if ARNEB_DOWNLOAD_URL="http://127.0.0.1:$port" sh "$root/scripts/install.sh" \
    --version v0.0.2 --dir "$work/bin4" 2>"$work/err"; then
    echo "error: install.sh succeeded for a release without builds" >&2
    exit 1
fi
grep -q 'builds may still be uploading' "$work/err" || {
    cat "$work/err" >&2
    exit 1
}

echo "ok"
