# Arneb plugin for Claude Code

Gives Claude Code SQL over Parquet, CSV and newline-delimited JSON files.

- **MCP server:** `arneb mcp --read-only`, an embedded engine in a local
  process. Queries read files directly by path, and nothing is written.
- **Skill `query-data`:** how to read files, run and page through queries,
  and keep results small.

## Install

The plugin starts the `arneb` binary, so install that first. Releases are
source releases for now:

```bash
cargo install --git https://github.com/formosa-ventures/arneb arneb-server --locked
```

Then add this repository as a marketplace and install the plugin:

```bash
claude plugin marketplace add formosa-ventures/arneb
claude plugin install arneb@arneb
```

## A server instead of local files

To give Claude a running Arneb cluster's catalogs instead of local files,
skip the plugin and register the server's `/mcp` directly. The token is an
Arneb API token:

```bash
claude mcp add --transport http arneb https://<host>/mcp \
  --header "Authorization: Bearer $ARNEB_TOKEN"
```

You can also use `arneb mcp --url https://<host>/mcp` over stdio. See the
[MCP guide](https://github.com/formosa-ventures/arneb/blob/main/docs/guide/mcp.md).
