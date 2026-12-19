# Install

Releases after v0.3.4 ship a prebuilt `arneb` binary for macOS and
Linux, on x86_64 and arm64. It is one file with no runtime dependencies: the
same binary runs `arneb sql`, `arneb mcp`, `arneb serve` and the rest.

| Platform | Target |
|---|---|
| macOS 11 or newer, Apple silicon | `aarch64-apple-darwin` |
| macOS 11 or newer, Intel | `x86_64-apple-darwin` |
| Linux arm64, glibc 2.35 or newer | `aarch64-unknown-linux-gnu` |
| Linux x86_64, glibc 2.35 or newer | `x86_64-unknown-linux-gnu` |

glibc 2.35 or newer means Ubuntu 22.04, Debian 12, RHEL 10 or later. On
Alpine and other musl-based systems, use the
[container image](./kubernetes.md) or [build from source](#from-source).

## Install script

```bash
curl -fsSL https://github.com/formosa-ventures/arneb/releases/latest/download/install.sh | sh
```

The script picks the archive for your OS and CPU, checks it against the
release's `.sha256` file, and puts `arneb` in `~/.local/bin`. Options go
after `sh -s --`:

```bash
# A given release, into another directory
curl -fsSL https://github.com/formosa-ventures/arneb/releases/latest/download/install.sh \
  | sh -s -- --version v0.3.5 --dir /usr/local/bin
```

| Option | Variable | Default |
|---|---|---|
| `--version TAG` | `ARNEB_VERSION` | the latest release |
| `--dir DIR` | `ARNEB_INSTALL_DIR` | `~/.local/bin` |
| | `ARNEB_DOWNLOAD_URL` | `https://github.com/formosa-ventures/arneb/releases/download` (assets are read from `<url>/<tag>/<file>`) |

It needs `curl` or `wget`, `tar`, and `sha256sum`, `shasum` or `openssl`.

## Homebrew

```bash
brew install formosa-ventures/tap/arneb
```

`brew upgrade arneb` picks up new releases. The formula installs the same
release archives.

## cargo binstall

[`cargo binstall`](https://github.com/cargo-bins/cargo-binstall) downloads
the release archive instead of compiling. The binary's crate is
`arneb-server`, which is not on crates.io, so point binstall at the
repository:

```bash
cargo binstall --git https://github.com/formosa-ventures/arneb arneb-server
```

## Manual download

Every [release](https://github.com/formosa-ventures/arneb/releases) has
`arneb-<tag>-<target>.tar.gz` for each target in the table above, a
`.sha256` file next to each, and `SHA256SUMS` for all of them:

```bash
tag=v0.3.5 target=aarch64-apple-darwin
curl -fsSLO "https://github.com/formosa-ventures/arneb/releases/download/$tag/arneb-$tag-$target.tar.gz"
curl -fsSLO "https://github.com/formosa-ventures/arneb/releases/download/$tag/arneb-$tag-$target.tar.gz.sha256"
shasum -a 256 -c "arneb-$tag-$target.tar.gz.sha256"   # or sha256sum -c on Linux
tar -xzf "arneb-$tag-$target.tar.gz"
./arneb-$tag-$target/arneb --version
```

## Check it works

```bash
arneb --version
arneb sql -c "SELECT 40 + 2 AS answer"
```

Next: [SQL from the command line](./sql-cli.md), [MCP Server](./mcp.md), or
[run a server](./quickstart.md#start-the-server).

## From source

With Rust 1.89.0 or later ([rustup](https://rustup.rs/)):

```bash
git clone https://github.com/formosa-ventures/arneb.git
cd arneb
cargo build --release      # target/release/arneb
```

The [Quickstart](./quickstart.md) covers building a given release from its
tag.

## Container image

`ghcr.io/formosa-ventures/arneb` runs a server; see
[Kubernetes](./kubernetes.md) for the image and the Helm chart.
