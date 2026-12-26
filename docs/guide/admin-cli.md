# Operating a server from the command line

`arneb admin` operates a running server through the manage routes of its
[HTTP API](/guide/http-api): queries, workers, admission limits, access
rules, users, tokens, catalogs, settings and the audit log. It is a thin
client: every command is one or two `/api/v2` calls, and the server
decides what is allowed.

```text
$ arneb login --server https://db.example.com:6432 --user alice
$ arneb admin workers drain worker-2
Dry run: drains worker worker-2: no new queries; 2 running queries finish on it
Apply this change? [y/N] y
drains worker worker-2: no new queries; 2 running queries finish on it
```

## Signing in

`arneb admin` signs in exactly as [`arneb sql` in remote mode](/guide/sql-cli#remote-mode)
does, with the same options, which may go before or after the command:

| Option | Meaning |
|---|---|
| `--server URL` | The server's Web port (pgwire port + 1000, e.g. `https://db.example.com:6432`). |
| `--profile NAME` | A profile from `~/.config/arneb/config.toml` (also `ARNEB_PROFILE`). [`arneb login`](/guide/sql-cli#arneb-login-and-profiles) writes one. |
| `--user USER` | HTTP Basic; the password comes from `ARNEB_PASSWORD`, or is asked for. |
| `--token-file PATH` | An API token in a file. |
| `--ca-cert PATH` | Trust this PEM CA for the server's TLS certificate. |

The credential is the first found of `--token-file`, `--user`,
`ARNEB_TOKEN`, then the profile's token or user. A profile's token, user and
CA are only sent to that profile's server. With no `--server` and no
profile named, `arneb admin` uses the `default` profile, the one
`arneb login` writes when no profile is named.

Changes need the manage privilege (`[access_control] admin_users`, or a
`system_information` rule that allows `write`; see
[Access control](/guide/access-control)), and the server must run with
`[auth] type = "password"`. A caller without it gets `forbidden` from the
dry run, before anything is asked.

## Commands

| Command | Route |
|---|---|
| `whoami` | `GET /api/v2/whoami` |
| `queries ls [--state S]` | `GET /api/v2/queries` |
| `queries get ID` | `GET /api/v2/queries/{id}` |
| `queries kill ID` | `DELETE /api/v2/queries/{id}` |
| `workers ls [--limit N]` | `GET /api/v2/workers` |
| `workers get ID` | `GET /api/v2/workers/{id}` |
| `workers cordon\|drain\|uncordon ID` | `POST /api/v2/workers/{id}/cordon\|drain\|uncordon` |
| `admission get` | `GET /api/v2/admission` |
| `admission set [--max-running N] [--max-queued N]` | `PUT /api/v2/admission` |
| `admission reset` | `DELETE /api/v2/admission` |
| `rules get` | `GET /api/v2/access-rules` |
| `rules set --file PATH` | `PUT /api/v2/access-rules` |
| `rules clear` | `DELETE /api/v2/access-rules` |
| `users ls [--limit N]` | `GET /api/v2/users` |
| `users create NAME [--password-stdin]` | `POST /api/v2/users` |
| `users set-password NAME [--password-stdin]` | `PATCH /api/v2/users/{name}` |
| `users rm NAME` | `DELETE /api/v2/users/{name}` |
| `tokens ls` | `GET /api/v2/tokens` (yours) |
| `tokens ls --for-user USER [--limit N]` | `GET /api/v2/users/{name}/tokens` |
| `tokens create [--for-user USER] [--name N] [--expires-in-days D] [--read-only] --show-token\|--save-to PATH` | `POST /api/v2/tokens`, or `POST /api/v2/users/{name}/tokens` |
| `tokens revoke ID [--for-user USER]` | `DELETE /api/v2/tokens/{id}`, or `DELETE /api/v2/users/{name}/tokens/{id}` |
| `catalogs ls [--limit N]` | `GET /api/v2/catalog-configs` |
| `catalogs get NAME` | `GET /api/v2/catalog-configs/{name}` |
| `catalogs create --file PATH` | `POST /api/v2/catalog-configs` |
| `catalogs update NAME --file PATH` | `PUT /api/v2/catalog-configs/{name}` |
| `catalogs drop NAME` | `DELETE /api/v2/catalog-configs/{name}` |
| `settings get` | `GET /api/v2/settings` |
| `settings set --slow-query-threshold-ms MS` | `PATCH /api/v2/settings` |
| `reseed` | `POST /api/v2/state/reseed` |
| `audit [--limit N] [--cursor SEQ] [--for-user USER] [--action A]` | `GET /api/v2/audit` |

`arneb admin <command> --help` describes each one.

`rules get` prints the rules as a rules file, and `catalogs get` prints the
catalog's spec, so the output can be edited and sent back:

```bash
arneb admin rules get > rules.json
$EDITOR rules.json
arneb admin rules set --file rules.json

arneb admin catalogs get pg > pg.json      # secrets read "<redacted>"
$EDITOR pg.json                            # a "<redacted>" secret keeps the stored one
arneb admin catalogs update pg --file pg.json
```

`--file -` reads the JSON from stdin.

## Dry run first

Every change is sent twice. First as a dry run (`?dry_run=true`): the
server checks it exactly as it would the real call, changes nothing, and
answers with a one-sentence summary and any warning, which `arneb admin`
prints on stderr. Then, once confirmed, for real.

- In a terminal, `arneb admin` asks `Apply this change? [y/N]`. Anything
  but `y` or `yes` applies nothing and exits with status 1.
- `--yes` (`-y`) applies without asking. The summary is still printed.
- `--dry-run` prints the summary and stops.
- When stdin is not a terminal (a script, CI, a pipe) and `--yes` is not
  given, the change is not applied and `arneb admin` exits with status 2
  at once, instead of waiting for an answer that cannot come. So
  `users create --password-stdin` needs `--yes`.
- A dry run that says the change is a no-op (`changed: false`, such as
  cordoning a cordoned worker) prints `Nothing to change.` and applies
  nothing.

The caller's own tokens are the exception: `POST /api/v2/tokens` and
`DELETE /api/v2/tokens/{id}` have no dry run on the server. For those,
`arneb admin` builds the summary itself, from the request and from your
token list, says so in the summary, and confirms the same way.

## Output

By default reads print a table on stdout, and changes print the server's
summary on stdout (warnings and notes go to stderr). `--output json`
prints the server's JSON as it is instead, for scripts:

```bash
arneb admin queries ls --state running --output json | jq -r '.queries[].query_id'
arneb admin workers cordon worker-3 --yes --output json | jq .result.scheduling
```

A change prints the [manage envelope](/guide/http-api#dry-runs-and-the-response-envelope)
of the applied call, or with `--dry-run` that of the dry run. For your own
tokens, which have no envelope on the server, `arneb admin` prints one in
the same shape, with the server's reply in `result`.

`arneb admin` exits with status 0 on success, 1 when the server refused or
failed the call (the message is the server's
[error](/guide/http-api#errors), as `arneb sql` shows it) or the change
was declined, and 2 when the command line cannot run (no server, a file
that cannot be read, a change that cannot be confirmed).

## Tokens

Tokens are never printed: `tokens ls` shows ids, names and times, and the
token a profile holds is never shown. A new token is the one exception,
since the server returns it only once. `tokens create` therefore needs one
of:

- `--show-token`: print it on stdout, once, after a warning on stderr;
- `--save-to PATH`: write it to a new file, mode `0600`, and print nothing
  secret. The file is created before the token is issued, so an existing
  path or one that cannot be created is refused first; if the token is
  then not issued, the empty file is removed again.

`--read-only` issues a [read-only token](/guide/http-api#read-only-tokens).
A server too old to support it issues one with all of the user's rights
instead: the command then fails, does not show or save the token, and prints
the command that revokes it.

With `--output json` the token is in `result.token` only with
`--show-token`.

```bash
arneb admin tokens create --name ci --expires-in-days 30 --save-to ci.token --yes
arneb admin tokens create --for-user etl --name nightly --show-token
arneb admin tokens create --name agent --read-only --save-to agent.token --yes
arneb admin tokens revoke 0123456789abcdef
```

`tokens revoke` takes the 16-hex id (the part after `arneb_`); anything
else is refused without being echoed, in case it is a whole token.

Tables and summaries escape control characters (`\u{1b}`, `\n`, ...),
since query text, user names and audit targets are chosen by other users;
`--output json` is unchanged.

## Passwords

`users create` and `users set-password` ask for the new password twice on
the terminal, without echo, or read it from the first line of stdin with
`--password-stdin` (then pass `--yes`, since stdin cannot also confirm).
The password is never printed, logged or audited.
