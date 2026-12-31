# HTTP API

The Web port (pgwire port + 1000, for example `6432`) serves a JSON HTTP API
next to the Web UI. It is how a script or an agent operates a running server
without a browser or a shell: sign in, mint an API token, then list and
cancel queries and read cluster state.

- `/api/v2` is the stable, headless API. Every error uses one
  [error envelope](#errors).
- `/api/v1` is what the Web UI uses. Its paths and JSON shapes are unchanged;
  under password auth it now needs credentials too.

The same API token also works as the password for
[pgwire and the Trino listener](#tokens-as-passwords), so one credential
covers every protocol.

The same operations are also available as tools for AI agents over the
[Model Context Protocol](/guide/mcp), at `/mcp` on this port.

## Authentication

Authentication follows `[auth] type` (see
[Authentication](/guide/configuration#authentication)).

Under `type = "password"`, every route needs credentials except:

- `GET /api/v1/info`
- `GET /api/v2/health`
- `GET /api/v2/openapi.json`
- `POST /api/v2/sessions`
- the static Web UI files (the page itself asks you to sign in)

`/metrics` also stays open unless `[web] metrics_auth = true` (or
`ARNEB_WEB_METRICS_AUTH=true`); see [Web UI](/guide/configuration#web-ui).

Send one of these on each request:

| Credential | Header | Notes |
|---|---|---|
| API token | `Authorization: Bearer arneb_…` | For scripts and agents. Revocable, optional expiry. |
| Session token | `Authorization: Bearer arneb_s_…` | For the Web UI. Lives 8 hours in the server's memory. |
| Password or API token | `Authorization: Basic <base64 user:password>` | The password may be an API token. |

A missing or invalid credential gets `401` with
`WWW-Authenticate: Bearer realm="arneb"`.

With [`[oauth]`](/guide/configuration#oauth), `/mcp` also takes an OAuth
access token (a JWT) from the configured identity provider, and its `401`
challenge becomes `Bearer realm="arneb", resource_metadata="<url>"`. The
route below is public and exists only then (otherwise `404`):

| Route | Answers |
|---|---|
| `GET /.well-known/oauth-protected-resource/mcp` (the well-known path plus the path of `[oauth] resource`, and the bare well-known path when that path is exactly `/mcp`; any other path under it is `404`) | [RFC 9728](https://www.rfc-editor.org/rfc/rfc9728) metadata: `resource`, `authorization_servers`, `bearer_methods_supported`, `scopes_supported` when `required_scopes` is set. `Cache-Control: max-age=300`, CORS open. |

A JWT on any `/api` route is an invalid bearer (`401`), and a token that
fails validation gets the same `401` body as any other bad credential. A valid token
for a user that does not exist is `403 forbidden`. See [MCP Server: OAuth](/guide/mcp#oauth).

Under `type = "none"` there is nothing to prove. The caller is the user in
the `X-Arneb-User` header, or `anonymous`. The `queries` access rules are
not applied, and the session and token routes answer `auth_disabled`.

Use TLS in front of the Web port when it is reachable beyond the machine:
bearer tokens and Basic credentials are sent in the clear over plain HTTP.

### Sessions

A session is a short-lived login for browsers. Exchange a user and password
(not an API token) for a session token:

```bash
curl -s -X POST http://127.0.0.1:6432/api/v2/sessions \
  -H 'Content-Type: application/json' \
  -d '{"user":"alice","password":"secret"}'
# {"token":"arneb_s_…","expires_ms":1767000000000}
```

Sessions are kept in memory, last 8 hours, and are lost when the coordinator
restarts. A user has at most 16 (a new one ends their oldest), and the
server holds at most 10,000. `DELETE /api/v2/sessions/current` with the
session token ends it. Session tokens never work on pgwire or Trino. A
token-shaped password at login is refused like a wrong password.

## API tokens

An API token is a credential for automation. It looks like
`arneb_<16 hex>_<43 base64url>`: the 16 hex characters are its id and the
rest is the secret.

```bash
# Mint a token with a session (or with Basic, or another token)
curl -s -X POST http://127.0.0.1:6432/api/v2/tokens \
  -H "Authorization: Bearer $SESSION" \
  -H 'Content-Type: application/json' \
  -d '{"name":"ci","expires_in_days":30}'
# {"token":"arneb_0123456789abcdef_…","id":"0123456789abcdef","name":"ci",
#  "created_ms":…,"expires_ms":…}
```

- The plaintext token is in this response only. The server stores a salted
  hash (the same SCRAM verifier format as a password), so it cannot show it
  again.
- `name` (at most 128 characters) and `expires_in_days` (an integer from 1
  to 3650) are optional. Without an expiry the token lives until revoked.
- `read_only` (default `false`) limits the token to reading: see
  [read-only tokens](#read-only-tokens).
- A user can hold at most 100 live tokens. Revoke unused ones.
- A token minted with another token (or with Basic using a token) cannot
  outlive it: its expiry is clamped to the parent's, and the response says so
  in `hint`.
- Tokens belong to the caller. `GET /api/v2/tokens` lists only your own
  (id, name, created and expiry times, `read_only`, never the secret), and
  `DELETE /api/v2/tokens/{id}` revokes one of yours. Another user's id is
  `404`.
- Revocation is immediate on every protocol: pgwire, Trino and the Web API
  all refuse the token on the next request or connection. An already
  established pgwire connection is not closed: new connections and new
  requests are refused.
- Changing a user's `password_hash` in `[[auth.users]]`, or removing the
  user, revokes all of their tokens on the next start (see
  [State](/guide/configuration#state)).
- Tokens are stored in the [state file](/guide/configuration#state). With no
  `[state] path` they live in memory, the response carries
  `"persistent": false` and a hint, and they are lost when the coordinator
  restarts.

### Read-only tokens

A token issued with `"read_only": true` reads what its user may read and
changes nothing, whatever the access rules allow the user:

```bash
curl -s -X POST http://127.0.0.1:6432/api/v2/tokens \
  -H "Authorization: Bearer $SESSION" -H 'Content-Type: application/json' \
  -d '{"name":"agent","read_only":true}'
# {"token":"arneb_…","id":"…","name":"agent",…,"read_only":true}
```

- Statements that write (`CREATE`, `DROP`, `INSERT`, `DELETE`, `COPY`) are
  refused on every protocol: pgwire, Trino, `/api/v2` and `/mcp`, with the
  token as a bearer or as a password.
- The manage actions, cancelling another user's query and issuing tokens are
  `forbidden`, also when the user has the manage privilege. What the user may
  observe stays visible.
- The one change it may make is to revoke itself.
- The response repeats `read_only`. A server before 0.3.7 ignores the field
  and issues a token with all of the user's rights, so check it when you do
  not know the server's version; `arneb login --read-only` and
  `arneb admin tokens create --read-only` do.
- Revoke read-only tokens before downgrading a server below 0.3.7: the older
  version does not know the limit and gives them all of their user's rights.

### Tokens as passwords

A token is accepted wherever the user's password is:

```bash
psql "host=127.0.0.1 port=5432 user=alice password=$TOKEN" -c 'select 1'
trino --server https://coordinator:8080 --user alice --password   # paste the token
curl -u "alice:$TOKEN" https://coordinator:8080/v1/info
```

On pgwire the token goes through the normal SCRAM exchange, so it never
crosses the network. On Trino the token is sent as a Basic password, so
password auth without `[tls]` is a startup error; disable the listener with
`--no-trino` if you only need pgwire (see
[Trino clients](/guide/trino-clients)).

## Errors

`/api/v2` errors share one body:

```json
{"error":{"code":"unauthenticated","message":"…","hint":"…"}}
```

`hint` says what to do next and is `null` when there is nothing to add.

| Code | HTTP | Meaning |
|---|---|---|
| `unauthenticated` | 401 | No valid credentials, or a wrong login. |
| `forbidden` | 403 | Authenticated, but the access rules deny it (killing another user's query, a manage action). |
| `manage_requires_auth` | 403 | A manage action, or cancelling another user's query over `/api/v2`, under `[auth] type = "none"`. |
| `not_found` | 404 | No such route, query or token, or one you may not see. |
| `invalid_argument` | 400 (405 for a wrong method) | A malformed request. |
| `auth_disabled` | 409 | The route needs `[auth] type = "password"`. |
| `conflict` | 409 | The change clashes with the current state: the name exists, the object changed while the call was being prepared (retry), or the change would remove your own manage privilege. |
| `overloaded` | 503 | Too many pending password checks or sessions; retry (`Retry-After: 1`). |
| `auth_provider_unavailable` | 503 | `/mcp` with `[oauth]`: a JWT arrived and the identity provider's signing keys could not be fetched, so no verdict is possible (`Retry-After: 5`). API tokens, sessions and Basic are unaffected. |
| `audit_unavailable` | 503 | The [audit log](#audit-log) cannot be written, or the server is shutting down, so audited actions are refused before anything is applied; retry (`Retry-After: 5`). |
| `internal` | 500 | An unexpected failure; the server log has the detail. |

The [querying](#querying) routes add the codes in
[Querying errors](#querying-errors).

`/api/v1` keeps its historical `400` and `404` bodies; its new `401` and
`403` responses use the envelope.

## Routes

All `/api/v2` routes need credentials, except `health`, `openapi.json` and
`POST /sessions`.

| Method and path | Description |
|---|---|
| `GET /api/v2/health` | `{"status","version","auth"}`; `auth` is `none` or `password`. Open. |
| `GET /api/v2/openapi.json` | The [OpenAPI 3.1 document](#openapi) of `/api/v2`. Open. |
| `POST /api/v2/sessions` | Body `{"user","password"}`. Returns `201 {"token","expires_ms"}`. Open. |
| `DELETE /api/v2/sessions/current` | Ends the session whose token made the request (`204`). |
| `GET /api/v2/whoami` | `{"user","via"}`; `via` is `token`, `session`, `basic`, `oauth` or `unauthenticated`. |
| `POST /api/v2/tokens` | Mint a token (see above). `201`. |
| `GET /api/v2/tokens` | `{"tokens":[{"id","name","created_ms","expires_ms","read_only"}]}` for the caller. |
| `DELETE /api/v2/tokens/{id}` | Revoke the caller's token (`204`); an id that is not 16 lowercase hex is `invalid_argument`. |
| `GET /api/v2/queries` | Queries the caller may view. Same parameters and body as `/api/v1/queries`. |
| `GET /api/v2/queries/{id}` | One query; `404` if missing or hidden. |
| `DELETE /api/v2/queries/{id}[?dry_run=]` | [Cancel any query](#cancel-any-query) (`200`, the [manage envelope](#dry-runs-and-the-response-envelope)). |
| `GET /api/v2/cluster` | Cluster overview. |
| `GET /api/v2/cluster/workers` | The alive workers, with their lifecycle `state` and `scheduling`. |
| `GET /api/v2/workers[?limit=]` | The [bounded worker listing](#workers). |
| `GET /api/v2/workers/{id}` | One worker. |
| `POST /api/v2/workers/{id}/cordon\|drain\|uncordon[?dry_run=]` | [Cordon, drain or uncordon](#workers) a worker. |
| `GET /api/v2/admission` | The [admission limits](#admission-limits) and counters. |
| `PUT /api/v2/admission[?dry_run=]` | [Change the admission limits](#admission-limits). |
| `DELETE /api/v2/admission[?dry_run=]` | [Clear the stored limits](#admission-limits) and return to the config values. |
| `GET /api/v2/info` | Server version and role. |
| `GET /api/v2/audit` | The [audit log](#audit-log), newest first. |
| `GET /api/v2/access-rules` | The [access rules](#access-rules) in force. |
| `PUT\|DELETE /api/v2/access-rules[?dry_run=]` | Replace or clear the access rules. |
| `GET /api/v2/users[?limit=]` | The [users](#users), with their live token counts. |
| `POST /api/v2/users[?dry_run=]` | Create a user. |
| `PATCH\|DELETE /api/v2/users/{name}[?dry_run=]` | Change a user's password, or delete the user. |
| `GET /api/v2/users/{name}/tokens[?limit=]` | [Another user's tokens](#tokens-for-another-user). |
| `POST /api/v2/users/{name}/tokens[?dry_run=]` | Issue a token for that user. |
| `DELETE /api/v2/users/{name}/tokens/{id}[?dry_run=]` | Revoke one of that user's tokens. |
| `GET /api/v2/catalog-configs[?limit=]` | The [catalog definitions](#catalogs), secrets redacted. |
| `GET /api/v2/catalog-configs/{name}` | One catalog definition. |
| `POST /api/v2/catalog-configs[?dry_run=]` | Add a `hive` or `postgresql` catalog. |
| `PUT\|DELETE /api/v2/catalog-configs/{name}[?dry_run=]` | Change or drop a catalog. |
| `GET\|PATCH /api/v2/settings[?dry_run=]` | The [runtime settings](#settings) (the slow-query threshold). |
| `POST /api/v2/state/reseed[?dry_run=]` | [Re-seed](#re-seed) the state from the config file. |

The [querying](#querying) routes (`catalogs`, `explain`, `statements`) are
listed in their own section.

The `queries`, `cluster` and `info` bodies are the `/api/v1` JSON; only the
errors differ. The `/api/v1` routes are `/api/v1/queries`,
`/api/v1/queries/{id}` (GET, DELETE), `/api/v1/cluster`,
`/api/v1/cluster/workers` and `/api/v1/info`.

`?state=` on the query list keeps the queries in exactly that state, one of
`queued`, `planning`, `starting`, `running`, `finishing`, `finished`,
`failed` or `cancelled` (any case). `running` does not include `planning`,
`starting` or `finishing`. An unknown state filters nothing.

Both versions apply the [`queries` access rules](/guide/access-control)
to the list and detail: a query the caller may not `view` is hidden
(`404`). Cancelling follows the kill rule in
[Cancel any query](#cancel-any-query).

### OpenAPI

`GET /api/v2/openapi.json` serves an [OpenAPI 3.1](https://spec.openapis.org/oas/v3.1.0)
document of every `/api/v2` route: parameters, request and response bodies,
the security schemes (`bearerAuth`, `basicAuth`, and `claimedUser` for
`X-Arneb-User` under `[auth] type = "none"`) and the error envelope. Use it to
generate a client, or to give an agent framework typed tools, without
writing HTTP by hand:

```bash
curl -s http://127.0.0.1:6432/api/v2/openapi.json > arneb-openapi.json
npx openapi-typescript arneb-openapi.json -o src/arneb-api.d.ts   # TypeScript types, say
```

The same document is checked in at
[`docs/public/openapi.json`](https://github.com/formosa-ventures/arneb/blob/main/docs/public/openapi.json)
and published at <https://arneb.io/openapi.json>; its
`info.version` is `2`, while the served copy carries the server's version.
The server's tests fail when a route or a response field changes without
the document. Every error response is the
[error envelope](#errors) (`4XX` and `5XX` in the document); the codes each
route can answer are described on this page. The response schemas are closed
(`additionalProperties: false`, closed enums) so that the tests catch drift,
not as a compatibility promise: a client should ignore fields and enum values
(an `ErrorCode`, say) that it does not know, since later versions add them.

The server's tests also check each route's documented query parameters
against the struct its handler reads them into: the same names, types
(an `integer` parameter refuses text and, with a `minimum` of 0 or more,
negative numbers) and required-ness.

#### Typed clients

Two clients are held to the document:

- **TypeScript**:
  [`clients/typescript`](https://github.com/formosa-ventures/arneb/tree/main/clients/typescript)
  (not published to npm yet) has types generated from the document by
  [openapi-typescript](https://openapi-ts.dev) (`src/schema.d.ts`) and calls
  the API through [openapi-fetch](https://openapi-ts.dev/openapi-fetch/),
  so paths, parameters, bodies and responses are checked by the compiler.
  `runStatement` submits a statement, polls it, fetches every page and
  releases it:

  ```ts
  import { createArnebClient, runStatement, unwrap } from "@arneb/client";

  const arneb = createArnebClient({ baseUrl: "http://127.0.0.1:6432", token: "arneb_…" });
  const tables = unwrap(await arneb.GET("/api/v2/catalogs/{catalog}/schemas/{schema}/tables", {
    params: { path: { catalog: "datalake", schema: "tpch" }, query: { prefix: "line" } },
  }));
  const { columns, rows } = await runStatement(arneb, {
    sql: "SELECT l_returnflag, count(*) FROM lineitem GROUP BY 1",
    catalog: "datalake", schema: "tpch",
  });
  ```

  An error response or a failed statement throws `ArnebError` (`code`,
  `hint`, `status`). `status` is the HTTP status of an error response, and
  `null` for a statement that failed or was cancelled after it was accepted;
  a response without the error envelope (a proxy's HTML 502, an empty 5xx)
  has code `http_error`. Its CI job fails when the generated types differ from
  the document (`pnpm generate` rewrites them), and runs the
  [worked session](#worked-session) against a server
  (`ARNEB_BIN=target/debug/arneb pnpm test`).
- **Python**: the remote client of the [`arneb` package](/guide/python#remote-servers)
  is written by hand on the standard library. Its tests run it against a
  scripted server and against a real one, and fail when it sends a request
  the document does not describe (path, method, query parameter, body), when
  an answer does not validate against the document, when it reads a field
  the document does not list, or when an error code has no exception class.

## Querying

An agent or script can run SQL and explore the catalog over HTTP, with no
driver. The routes live on the coordinator's Web port (standalone or
coordinator; a worker answers `404`). They run as the authenticated user, with
exactly the visibility and privileges that user has over Trino or pgwire:
an object the user may not see answers like one that does not exist.

Statements are asynchronous. Submit one, optionally wait a moment for it,
then poll, fetch result pages, or cancel. The statement id is the query id,
so `GET /api/v2/queries/{id}` shows the same query with `source: "api"`.
Only the submitting user can poll, fetch or cancel a statement.

| Method and path | Description |
|---|---|
| `GET /api/v2/catalogs` | List catalogs. |
| `GET /api/v2/catalogs/{c}/schemas` | List schemas. |
| `GET /api/v2/catalogs/{c}/schemas/{s}/tables` | List tables. |
| `GET /api/v2/catalogs/{c}/schemas/{s}/tables/{t}?limit=` | Columns (with Trino types) and statistics. |
| `GET /api/v2/catalogs/{c}/schemas/{s}/tables/{t}/sample?rows=` | Sample rows, as a statement status (default 10, at most 100; never more than the server's `max_rows`). |
| `GET /api/v2/catalogs/{c}/schemas/{s}/tables/{t}/profile?rows=&limit=` | Per column, the NULLs, distinct values and min/max over the first `rows` rows (default 50000, at most 5000000), and whether that was the `whole_table`; `limit` caps the columns as for describe. See [Profiling a table](/guide/mcp#profiling-a-table). |
| `POST /api/v2/explain` | Plan a query without running it. |
| `POST /api/v2/statements` | Submit a statement. `201` with a `Location` header. |
| `GET /api/v2/statements/{id}?wait_ms=` | Poll a statement. |
| `GET /api/v2/statements/{id}/results?cursor=&max_bytes=` | Fetch a page of rows. |
| `DELETE /api/v2/statements/{id}` | Cancel a queued or running statement, or release one that has ended. Returns the status. |

The three listings take `?prefix=` (case-insensitive) and `?limit=`, and
return `{"items":[{"name"}],"total","truncated"}`. Path segments are used
literally (percent-decoded), with no case folding.

A table description is `{"catalog","schema","table","columns","truncated",
"statistics"}`. `columns` holds at most `?limit=` columns in table order
(default `default_max_rows`, ceiling `max_rows`, the same bounds as the
listings), and `truncated` is `true` when columns beyond the limit were
dropped.

### Submit and poll

```json
POST /api/v2/statements?wait_ms=2000
{"sql":"SELECT l_orderkey, l_quantity FROM lineitem","catalog":"datalake","schema":"tpch","max_rows":100}
```

`catalog`, `schema` and `max_rows` are optional. The API is stateless per
statement, so session statements (`USE`, `SET SESSION`, `PREPARE`, ...) are
refused with `invalid_argument`; pass `catalog` and `schema` in the body
instead. `SHOW` works.

Three more optional fields are guardrails for agents:

- `read_only` (`true`): the statement may not write (`CREATE`, `DROP`,
  `INSERT`, `DELETE`, `COPY ... TO`); a write fails with `forbidden`. A
  server with [`[agent_api] read_only`](/guide/configuration#agent-query-api)
  runs every statement this way.
- `max_scan_bytes`: a scan-byte budget. Before the statement is admitted,
  it is planned as [`POST /explain`](#explain) does and the `size_bytes` of
  its table scans are added up; when that is more than the budget, the
  statement fails with `exceeded_scan_budget` without running (its error
  names the estimate and the largest scan). Scans of unknown size count as
  0, so only a known overrun is refused. `COPY ... TO` is estimated by
  the query it copies, a `DELETE` by the rows it reads; a statement that
  reads tables but cannot be planned for the estimate fails with its
  planning error without running. It
  defaults to `[agent_api]
  max_scan_bytes` and may not exceed it (`invalid_argument`). Table samples
  and profiles read a bounded number of rows and are not held to it.
- `tags`: up to 16 `"key": "value"` pairs, such as
  `{"agent": "claude-code", "task": "weekly-report"}`. They are listed with
  the query in `GET /api/v2/queries` (`"tags"`, omitted when empty), the
  `tags` column of `system.runtime.queries` (`agent=claude-code,task=…`) and
  the `parameters` of a [`query.cancel`](#audit-log) audit entry. Keys are 1
  to 64 ASCII letters, digits, `_`, `-` or `.`; values are trimmed, then
  must be 1 to 256 bytes with no `,` or control character; anything else
  (a blank value included) is `invalid_argument`.

The reply is a status:

```json
{"id":"…","state":"finished","queue_position":null,"elapsed_ms":41,
 "update_type":null,
 "columns":[{"name":"l_orderkey","type":"bigint"},{"name":"l_quantity","type":"bigint"}],
 "total_rows":2,"truncated":false,"truncated_by":null,"truncated_hint":null,"truncated_summary":null,"max_rows":100,
 "first_page":{"rows":[[1,17],[2,36]],"…":"…"},"error":null}
```

`state` is `queued`, `running`, `finished`, `failed` or `cancelled`.
`queue_position` is the statement's current place in the admission queue
(1 = next), read at each poll, and `null` unless it is queued. A
statement that finishes inside `wait_ms` carries its first page inline;
otherwise poll with `GET /statements/{id}?wait_ms=` (long-poll) until it is
terminal, then fetch pages with `GET /statements/{id}/results?cursor=N`,
where `cursor` is the row offset (default 0).

`DELETE /statements/{id}` cancels a statement that is still queued or
running; it stays, so a later poll shows `cancelled` and why. On a statement
that has ended (finished, failed or cancelled) it releases it: the reply is
its final status (with `first_page: null`), the id answers `not_found` from
then on, and its retained rows stop counting against the budgets, at once or,
if a page fetch of it is in flight, once that fetch finishes. A statement
that finishes while the DELETE is cancelling it counts as ended and is
released the same way.
So a client that is done with a result should delete it rather than wait for
the idle timeout.

A statement that fails after submission is still `200`/`201`: the status has
`state: "failed"` and an `error` object. HTTP error statuses are for the
request itself.

DDL and DML (`CREATE`, `INSERT`, `DELETE`, ...) are not supported over this
API in this release: they fail with an error, as on the Trino path. Writes
will come with write-privilege enforcement in a later release.

### Explain

```bash
curl -s -X POST http://127.0.0.1:6432/api/v2/explain \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT count(*) FROM lineitem","catalog":"datalake","schema":"tpch"}'
# {"plan":"…","plan_truncated":false,
#  "scans":[{"table":"datalake.tpch.lineitem","row_count":6001215,"size_bytes":…}],
#  "estimated_scan_bytes":…}
```

Explain plans only: it is not admitted or tracked, and does not run
`ANALYZE`. Submit `EXPLAIN ANALYZE ...` as a statement for that. A size is
`null` when the connector does not know it. The plan text is cut at
`default_page_bytes` (on a character boundary) and `plan_truncated` says
so; `scans` keeps one entry per table scan, those of scalar subqueries
included.

### Limits and truncation

Every response that returns data is bounded by rows and by bytes. When
something is cut, the response says so (`truncated`) and gives the full
count when it is known. A statement keeps at most `max_rows` rows. A cell longer than `max_cell_bytes`
is cut on a character boundary and ends with `…`, and the page counts it in
`truncated_cells`. A string is measured as its UTF-8 text (JSON quoting and
escapes do not count); any other value is measured as its JSON. A page holds as many rows as fit in `max_bytes`, but always at
least one, so a single wide row can make a page larger than `max_bytes`
(each of its cells is still capped at `max_cell_bytes`).

`max_rows` also bounds execution. A query stops producing rows once it has
`max_rows + 1` of them (one extra, to tell whether there are more), so a
`SELECT *` over a large table with `max_rows=100` reads only what it needs
for 101 rows, and an `ORDER BY` keeps the top rows instead of sorting
everything. The cost is that a result cut by `max_rows` has no exact count:
`total_rows` is the number of rows the query produced when that is at most
`max_rows` (even if a byte limit kept fewer of them), and `null` when
execution stopped at `max_rows + 1`. To count a large result, run
`SELECT count(*)`. Aggregations, joins and sorts still read all their
input; only the rows they emit are capped.

Retained rows are also bounded by memory, while the query runs and after:
a statement keeps at most `max_retained_bytes` of Arrow data, one user's
statements together at most `max_user_retained_bytes`, and all statements
together at most `max_total_retained_bytes`; running statements count as
they collect. Rows are kept as the query produces them, on a standalone
server and on a coordinator with workers alike (the final stage streams
into the statement). Strings and binary values are cut to what a page can
show (`max_cell_bytes`) as they are kept, and a dictionary shared by
several batches counts once.

When the user's share or the server budget is short, the server evicts
statements that have ended and still hold rows, but only when the
evictable ones free enough to cover the shortfall (one a request is still
holding, such as a page fetch or a poll, is skipped). They are evicted one
at a time, only until the shortfall is covered, and the shortfall is
checked again before each, so one that went away meanwhile evicts nothing. Victims are taken in this order: for the user's share,
the user's own; for the server budget, the user's own first, then other
users'. Within each, fully read ones go first (the last page was fetched,
or the first page held everything), then the least recently used. An
evicted statement answers `not_found` with a message saying it was evicted
and a hint to resubmit it. When eviction cannot cover the shortfall, the
rows past the limit are dropped (still counted) and the statement finishes
with `truncated: true`.

If not even the first row fits as is, it is kept in the form a page shows
it: each oversized cell (a long list, map or struct, say) becomes its cut
string. That form still has to fit the limits. When it does not, the
statement keeps no rows, and `truncated_hint` says the first row alone was
too large. `truncated_by` says which limit cut the result, so an agent can
react:

A truncated result also has `truncated_summary`: for each column, its
NULL count and smallest and largest value over the first rows the
statement produced, kept or not, including the rows dropped for bytes.
`rows` says how many it covers. Execution stops after `max_rows + 1`
rows, so for `truncated_by: max_rows` the summary covers only those, in
the order they came, and `complete` is false: the rows never produced may
have a wider range. Run an aggregate (`min`, `max`, `count`) for the whole
result's. `complete` is true when every row was produced and some were
dropped for bytes. `min` and `max` are null for booleans and nested types,
and long values are cut as cells are; a cut `max` is a prefix, not an
upper bound.

```json
"truncated_summary":{"rows":1001,"complete":false,"columns":[
  {"name":"l_shipdate","nulls":0,"min":"1996-01-02","max":"1996-03-14"},
  {"name":"l_comment","nulls":0,"min":" Tiresias ","max":"zzle? slyly fi…"}]}
```

| `truncated_by` | Cause | What to do |
|---|---|---|
| `max_rows` | More than `max_rows` rows. | Add `LIMIT`, a filter or an aggregate, or raise `max_rows`. |
| `max_retained_bytes` | The kept rows reached the per-statement byte limit. | Select fewer or narrower columns. |
| `user_budget` | Your statements' retained results reached your share. | `DELETE` statements you are done with, or wait for running ones to finish. |
| `server_budget` | Retained results across the server hit the global budget. | Retry later; results free up as statements are deleted, evicted or reaped. |
| `null` | Nothing was cut. | |

A request value above its ceiling is refused with `invalid_argument` and a
hint naming the ceiling; it is never silently clamped. That includes
`wait_ms`, `max_rows`, `max_bytes`, `rows` and `limit`. The one server-side cap is the
sample: `rows` (or its default of 10) is lowered to the server's `max_rows`
when that is smaller, so a small configured ceiling shortens a sample instead
of failing it. A malformed JSON body or
query parameter is also `invalid_argument`.

| `[agent_api]` field | Env var | Default |
|---|---|---|
| `default_max_rows` | `ARNEB_AGENT_DEFAULT_MAX_ROWS` | 1000 |
| `max_rows` | `ARNEB_AGENT_MAX_ROWS` | 10000 |
| `default_page_bytes` | `ARNEB_AGENT_DEFAULT_PAGE_BYTES` | 262144 |
| `max_page_bytes` | `ARNEB_AGENT_MAX_PAGE_BYTES` | 4194304 |
| `max_cell_bytes` | `ARNEB_AGENT_MAX_CELL_BYTES` | 8192 |
| `max_retained_bytes` | `ARNEB_AGENT_MAX_RETAINED_BYTES` | 67108864 (64 MiB) |
| `max_user_retained_bytes` | `ARNEB_AGENT_MAX_USER_RETAINED_BYTES` | 268435456 (256 MiB) |
| `max_total_retained_bytes` | `ARNEB_AGENT_MAX_TOTAL_RETAINED_BYTES` | 1073741824 (1 GiB) |
| `max_wait_ms` | `ARNEB_AGENT_MAX_WAIT_MS` | 10000 |
| `idle_timeout_secs` | `ARNEB_AGENT_IDLE_TIMEOUT_SECS` | 600 |

A user may hold 32 statements and the server 1024. At a cap, a new
submission evicts the least-recently-accessed statement that has ended
(finished, failed or cancelled; the user's own for the per-user cap), which
from then on answers `not_found` with a message saying it was evicted. So an unfetched finished result can be
lost once the user submits 32 newer statements. When every held statement
is still queued or running, the submission is refused with `overloaded`.
After `idle_timeout_secs` with no request for a statement, a finished one
is dropped and a running one is cancelled as abandoned. A statement with a
request long-polling it is never idle, and `idle_timeout_secs` must not be
shorter than `max_wait_ms`.

### Querying errors

Same envelope as above, with two optional fields: `location` (`{"line","column"}`
in the SQL) and `candidates` (the nearest existing names).

| Code | HTTP | Meaning |
|---|---|---|
| `syntax_error` | 400 | The SQL does not parse. |
| `catalog_not_found` | 404 | No such catalog, or one you may not see. |
| `schema_not_found` | 404 | No such schema, or one you may not see. |
| `table_not_found` | 404 | No such table, or one you may not see. |
| `column_not_found` | 400 | No such column; `candidates` suggests names. |
| `function_not_found` | 400 | No such function. |
| `type_mismatch` | 400 | Operand types do not fit. |
| `not_supported` | 400 | The engine does not support the statement. |
| `query_failed` | 400 | Any other error while running the statement. |
| `exceeded_memory` | 400 | The statement exceeded its memory limit. |
| `exceeded_time` | 400 | The statement exceeded its time limit. |
| `exceeded_scan_budget` | 400 | The statement's tables are estimated to hold more than its `max_scan_bytes`; it was not run. |
| `cancelled` | 409 | The statement was cancelled. |

`forbidden`, `overloaded`, `invalid_argument`, `not_found` and `internal`
are reused. For a statement, these codes appear in the status `error`
object (HTTP 200/201); for explain, discovery and a bad request, they are the
HTTP error.

### Worked session

```bash
H='Authorization: Bearer arneb_…'
B=http://127.0.0.1:6432/api/v2

curl -s -H "$H" "$B/catalogs/datalake/schemas/tpch/tables?prefix=line"
curl -s -H "$H" "$B/catalogs/datalake/schemas/tpch/tables/lineitem"

# Submit, waiting up to 2 s for the first page
curl -si -H "$H" -H 'Content-Type: application/json' -X POST "$B/statements?wait_ms=2000" \
  -d '{"sql":"SELECT l_returnflag, count(*) FROM datalake.tpch.lineitem GROUP BY 1"}'
# HTTP/1.1 201 Created
# Location: /api/v2/statements/0b9f…
# {"id":"0b9f…","state":"running",…}

# Still running: long-poll, then fetch pages
curl -s -H "$H" "$B/statements/0b9f…?wait_ms=10000"
curl -s -H "$H" "$B/statements/0b9f…/results?cursor=0&max_bytes=65536"

# Changed your mind
curl -s -H "$H" -X DELETE "$B/statements/0b9f…"
```

## Managing

[`arneb admin`](/guide/admin-cli) wraps every route in this section as a
command, with the dry run first.

### Dry runs and the response envelope

Every manage route takes `?dry_run=true|false` (default `false`; any other
value is `invalid_argument`). A dry run is authorized and validated exactly
like the real call, so a call you may not make is refused the same way as a
dry run. It changes nothing and is not audited.

Both dry and real runs answer `200` with one envelope:

```json
{"dry_run": false, "action": "query.cancel", "target": "0b9f…",
 "summary": "cancelled query 0b9f… owned by bob; it was running",
 "changed": true, "warning": null,
 "result": {"query_id": "0b9f…", "owner": "bob",
            "state_before": "running", "state": "cancelled"}}
```

- `summary` says what the call does (dry run) or did, in one sentence.
- `changed` is `false` for a no-op, such as cancelling a query that already
  ended. A no-op is not an error.
- `warning` is `null`, or a sentence on a side effect worth knowing.
- `result` is the action's result; a dry run has none.

### Cancel any query

`DELETE /api/v2/queries/{id}` cancels a query from any protocol (pgwire,
Trino, `/api/v2` statements) and stops it there: a pgwire client gets
`ERROR 57014 canceling statement due to user request`, a Trino client
`USER_CANCELED` `Query was killed by <user>`, and an `/api/v2` statement
turns `cancelled` with `Statement was cancelled by <user>`.

When the kill lands decides what it does:

- **Before the statement's work starts:** the work never runs.
- **During the step that completes the work, or after the work returned**
  (an `INSERT` that committed, say) but before the statement reported back:
  the kill stops nothing. A kill that arrives during a step waits for that
  step to end to find out. The response has `changed: false` and the
  query's real state (`state_before` and `state`, e.g. `running` until the
  statement reports back; `state` is `ended` when the query has meanwhile
  ended and left the history, so its final state is unknown), the audit
  entry records `effect`
  `already_ended`, and the client gets the statement's real result.
- **Between two steps of the work:** the work is stopped and the client
  gets the cancellation. This only says that the statement did not
  complete: anything an earlier step already did, or a parallel task that
  keeps running, is not undone, so a cancelled write may have taken effect
  in part (as before this release). Check before retrying it. (In this
  release the execution engine does not run DDL or DML statements, so no
  write can be cut short this way yet.)

The same rule applies to a protocol's own cancels: a Trino client's
`DELETE` of `nextUri`, `DELETE /v1/query/{id}`, the Trino and `/api/v2`
idle reapers, and `DELETE /api/v2/statements/{id}`. Two kills of the same
query at once share the first one's outcome: the second never reports a
cancel that did not happen. A Trino query that finished is stopped by a
cancel only while it pages out the rows of a read (a query or a plain
`EXPLAIN`); a finished write keeps its result even before the client
fetched its update count.

A kill that ends without an outcome (the server shut down mid-kill, say)
answers `500 internal`, and its audit entry says `interrupted`: it may or
may not have stopped the work. Check the query's state before retrying; a
retried cancel asks the same statement whether its work completed, so it
never reports a finished write cancelled. When the query already left the
history, `state` is the last state the cancel knew (`cancelled` only when
it cancelled the query).

Who may cancel, in this order:

1. The query's owner, in any auth mode (under `none`, the owner is the
   claimed `X-Arneb-User`). Not audited.
2. Otherwise, under `[auth] type = "none"`: refused with
   `manage_requires_auth`.
3. An explicit `queries` rule that allows `kill` for that owner. Without a
   rules file or a `queries` section, no rule grants it, so only the owner
   or a manager may cancel.
4. The manage privilege (`[access_control] admin_users`, or a
   `system_information` rule that allows `write`).
5. Otherwise `forbidden`, with a hint naming the rule that would allow it.

Cancelling another user's query is [audited](#audit-log) as `query.cancel`,
with `parameters.effect` `applied` or `already_ended`. A query the caller
may neither view nor kill is `not_found`, as is one that does not exist; a
manager finds every query.

```bash
curl -s -H "$H" -X DELETE "$B/queries/0b9f…?dry_run=true"
# {"dry_run":true,"action":"query.cancel","target":"0b9f…",
#  "summary":"cancels 1 query (0b9f…) owned by bob; it is running",
#  "changed":true,"warning":null}
```

A query that already ended, or ends during the call, answers `200` with
`changed: false` and a summary such as `query 0b9f… owned by bob already
finished; nothing to cancel`. A query that leaves the query history while
the kill settles answers `not_found`. In the rare case that a kill ends
without an outcome (a server fault), it answers `internal` (`500`), and the
query can be cancelled again.

`DELETE /api/v1/queries/{id}` answers `204` / `403` / `404` (or `500` for
a kill that ended without an outcome) and has no dry
run. Under password auth it uses the rule above, audited the same way, so it
can also answer `503 audit_unavailable` (with an error body and
`Retry-After: 5`) while the audit log is unwritable. Under
`[auth] type = "none"` any caller may cancel any query, as the Web UI always
could, and the cancel now really stops it.

Under `none`, any peer that can reach the Web port can therefore stop any
query (`/api/v1`), and `/api/v2` and MCP accept a claimed `X-Arneb-User` as
the owner. Do not expose the Web port under `none`: bind it to loopback or
use password auth.

### Workers

A cordon takes a worker out of scheduling on the coordinator: it gets no
new distributed query, and the queries it runs keep running. A drain is a
cordon that also watches those queries until none is left. Both are kept in
the state store and restored at startup, before workers can rejoin, so a
worker that restarts under the same id stays cordoned. Without a `[state]
path` the store is in memory, and each change warns that it is `lost on
restart`.

Each worker has two states:

- `state` is the lifecycle the worker reports: `active`, or `draining`
  after it got SIGTERM (see [Stopping a worker](/guide/distributed#stopping-a-worker)).
  It is `unknown` for an id that is not registered.
- `scheduling` is the coordinator's: `schedulable`, `cordoned`, `draining`
  (drain requested, distributed queries still run on it) or `drained`
  (drain requested, none runs on it). `drained` means no distributed query
  of this coordinator holds the worker any more; after a cancel, the
  worker's own task teardown may lag briefly behind it.

| Method and path | Privilege | Description |
|---|---|---|
| `GET /api/v2/workers?limit=` | observe | `{workers, truncated}`, sorted by id; `limit` defaults to `100`, at most `1000` (a larger value is `invalid_argument`). |
| `GET /api/v2/workers/{id}` | observe | One worker, or `not_found`. |
| `POST /api/v2/workers/{id}/cordon` | manage | Action `worker.cordon`. |
| `POST /api/v2/workers/{id}/drain` | manage | Action `worker.drain`. |
| `POST /api/v2/workers/{id}/uncordon` | manage | Action `worker.uncordon`. |

The listing holds every registered worker, alive or not, and every id with
a cordon, including a worker that never came back (`registered: false`).
A worker past its heartbeat deadline that the coordinator is still probing
is `"alive": false, "suspect": true` (see
[When a Worker Fails](/guide/distributed#when-a-worker-fails)). Each entry
is:

```json
{"worker_id": "worker-1", "address": "http://10.0.0.5:9091",
 "registered": true, "alive": true, "suspect": false, "version": "0.1.7",
 "state": "active", "scheduling": "draining", "running_queries": 2,
 "cordoned_since_ms": 1767000000000, "cordoned_by": "root",
 "last_heartbeat_secs_ago": 1}
```

The three actions answer with the [manage envelope](#dry-runs-and-the-response-envelope);
`result` is the worker after the change. They are [audited](#audit-log).

- Cordon or drain of an id the coordinator has never seen is `not_found`,
  with a hint naming `GET /api/v2/workers`. Uncordon also takes an id that
  only has a stored cordon, which removes it.
- Cordoning a cordoned worker, draining a draining one or uncordoning one
  that is not cordoned is a no-op (`changed: false`).
- Cordoning or draining the last schedulable worker is allowed, with a
  `warning` containing `no schedulable worker`. New distributed queries then
  fail with `no workers available for distributed execution (2 cordoned;
  uncordon one with POST /api/v2/workers/{id}/uncordon)` until a worker is
  uncordoned.

```bash
curl -s -H "$H" -X POST "$B/workers/worker-1/drain?dry_run=true"
# {"dry_run":true,"action":"worker.drain","target":"worker-1",
#  "summary":"drains worker worker-1: no new queries; 2 running queries finish on it",
#  "changed":true,"warning":null}
```

`GET /api/v1|v2/cluster/workers` stay arrays of the alive workers; each
entry gains `scheduling`.

### Admission limits

The [admission limits](/guide/configuration#admission-control) can change
while the server runs. A change is kept in the state store and wins over
`[admission]` at the next start (a WARN on `arneb::config` names each knob
it overrides). Without a `[state] path` the store is in memory, and each
change warns that it is `lost on restart`.

| Method and path | Privilege | Description |
|---|---|---|
| `GET /api/v2/admission` | observe | `{max_running_queries, max_queued_queries, running_queries, queued_queries, source}`. |
| `PUT /api/v2/admission` | manage | Action `admission.set`; body `{"max_running_queries"?, "max_queued_queries"?}`. |
| `DELETE /api/v2/admission` | manage | Action `admission.reset`; no body. Clears the stored limits and applies the config values now. |

`source` is `config` until a limit is set at runtime, then `state`.
`max_running_queries = 0` means unlimited. A stored value pins the limits
across restarts and config edits. To go back to the config,
`DELETE /api/v2/admission` (or the MCP `reset_admission_limits` tool)
removes the stored limits and applies the `[admission]` /
`ARNEB_MAX_*_QUERIES` values the server started with, at once and at every
later start. It takes `?dry_run=true` like `PUT`, is
[audited](#audit-log) with each knob's `{"from", "to"}`, and answers
`changed: false` when no limits are stored and the config values already
apply.

The `PUT` body needs at least one of the two fields; a field left out keeps
its value. Each value is a non-negative integer of at most 2^63 − 1 (`null` is
refused), and an unknown field is
`invalid_argument`. The answer is the [manage envelope](#dry-runs-and-the-response-envelope);
`result` is the `GET` view after the change. The action is
[audited](#audit-log) with `parameters` such as
`{"max_running_queries": {"from": 8, "to": 2}, "effect": "applied"}`.
Setting the values the server already has is a no-op (`changed: false`).

- Lowering `max_running_queries` below the running count stops nothing: new
  queries queue until fewer than the new cap run.
- Raising it, or setting `0`, admits queued queries at once, in arrival
  order, up to the new cap.
- Lowering `max_queued_queries` keeps the queries already queued; new ones
  are refused while the queue is at or over the new limit.

```bash
curl -s -H "$H" -X PUT "$B/admission?dry_run=true" \
  -H 'Content-Type: application/json' -d '{"max_running_queries": 2}'
# {"dry_run":true,"action":"admission.set","target":"admission",
#  "summary":"sets max_running_queries 8 → 2 (5 queries running, 0 queued): running queries finish; new queries queue until fewer than 2 run",
#  "changed":true,"warning":null}
```

### Runtime configuration

Under `[auth] type = "password"` the state store holds the access rules,
the users, the catalogs and the slow-query threshold, and the routes below
change them while the server runs. Each change is a manage action: it takes
`?dry_run=`, answers with the [envelope](#dry-runs-and-the-response-envelope),
is [audited](#audit-log), is written to the state store before the response
and survives a restart. Changes are serialized: one runs at a time. The
config file only seeds the state; see
[Upgrading to v0.2.0 (runtime config)](/guide/configuration#upgrading-to-v020-runtime-config)
for what wins at the next start.

Not runtime-editable: `[[tables]]` (the `file` catalog), the `memory`
catalog, the default catalog and schema, `admin_users`, `[audit]` retention,
ports, bind addresses and TLS.

#### Access rules

| Method and path | Privilege | Description |
|---|---|---|
| `GET /api/v2/access-rules` | manage | `{"rules": <rules JSON or null>, "from_config": bool}`. |
| `PUT /api/v2/access-rules` | manage | Action `access_rules.set`; the body is the whole [rules file](/guide/access-control) as JSON. |
| `DELETE /api/v2/access-rules` | manage | Action `access_rules.clear`; removes every rule, which allows everything. |

- `from_config` is `true` while the rules are the copy seeded from
  `rules_file`, and `false` after a runtime change or when there are no
  rules.
- A body that is not a valid rules file is `invalid_argument` with the
  parser's message.
- A change applies to every statement planned after the response, on every
  protocol, including connections already open. A statement already running
  keeps the rules it was checked with.
- **Lockout guard.** A change after which you would no longer hold manage is
  refused with `conflict`, also as a dry run. A user in
  `[access_control] admin_users` always keeps manage. See
  [access control](/guide/access-control#changing-rules-at-runtime).
- The audit entry names the rules by SHA-256, not their text.

```bash
curl -s -H "$H" "$B/access-rules" | jq '.rules' > rules.json
# edit rules.json, then preview and apply
curl -s -H "$H" -X PUT "$B/access-rules?dry_run=true" \
  -H 'Content-Type: application/json' --data-binary @rules.json
curl -s -H "$H" -X PUT "$B/access-rules" \
  -H 'Content-Type: application/json' --data-binary @rules.json
```

#### Users

| Method and path | Privilege | Description |
|---|---|---|
| `GET /api/v2/users` | manage | `{users: [{name, from_config, tokens}], truncated}` in name order; `limit` default 100, at most 1000. |
| `POST /api/v2/users` | manage | Action `user.create`; body `{"name", "password"}`. |
| `PATCH /api/v2/users/{name}` | manage | Action `user.set_password`; body `{"password"}`. |
| `DELETE /api/v2/users/{name}` | manage | Action `user.delete`. |

- Names are 1–64 characters of `A-Z a-z 0-9 _ . @ -`; passwords 8–1024
  characters. An existing name is `conflict`. The server stores a SCRAM
  verifier only; a password is never logged, audited or returned.
- A password change revokes all of the user's tokens (the preview says how
  many). A delete removes the user and their tokens.
- Both changes clear cached password checks across Web, Trino and Flight SQL.
  Web sessions end immediately. Flight SQL rejects the old session on the
  next RPC. **Open pgwire connections stay open** until they disconnect.
- A config user (`from_config: true`) that gets a new password is detached:
  the config file no longer manages it, and every start logs a WARN while
  the name is still in `[[auth.users]]`. Deleting a user that came from the
  config records a tombstone, so the next start does not add it back (it
  logs a WARN instead). A [re-seed](#re-seed) clears the tombstones.
- You may delete yourself; the preview warns you.

#### Tokens for another user

| Method and path | Privilege | Description |
|---|---|---|
| `GET /api/v2/users/{name}/tokens` | manage | `{user, tokens: [{id, name, created_ms, expires_ms, read_only}], truncated}`. |
| `POST /api/v2/users/{name}/tokens` | manage | Action `token.issue`; body as for [`POST /tokens`](#api-tokens). |
| `DELETE /api/v2/users/{name}/tokens/{id}` | manage | Action `token.revoke`. |

The issued token is in `result.token`, shown once, to you. The audit
`target` is the user, and the token is named by its 16-hex id only. Your own
tokens stay at `/api/v2/tokens`.

#### Catalogs

`/api/v2/catalog-configs` holds the definitions of the external catalogs
(`hive` and `postgresql`), with the `[[catalogs]]` fields. The
[`/api/v2/catalogs`](#querying) discovery routes are unchanged and show a new
catalog as soon as the change returns.

| Method and path | Privilege | Description |
|---|---|---|
| `GET /api/v2/catalog-configs` | manage | `{generation, catalogs: [{name, from_config, default, generation, spec}], truncated}`; `limit` default 100, at most 1000. |
| `GET /api/v2/catalog-configs/{name}` | manage | One definition. |
| `POST /api/v2/catalog-configs` | manage | Action `catalog.create`; the body is the spec, e.g. `{"name", "type", "connection_url", ...}`. |
| `PUT /api/v2/catalog-configs/{name}` | manage | Action `catalog.update`; the body is the whole new spec. |
| `DELETE /api/v2/catalog-configs/{name}` | manage | Action `catalog.drop`. |

- A new name (`POST`) is 1–63 characters of `a-z 0-9 _`, starting with a
  letter; `memory`, `file`, `system`, `information_schema` and `pg_catalog`
  are reserved. A `PUT` or `DELETE` accepts any existing name, so a
  config-seeded catalog such as `pg-prod` can still be updated (for example
  to rotate its password) and dropped. `type` is `hive` (needs `metastore_uri`) or `postgresql` (needs
  `connection_url`). A field that is not a `[[catalogs]]` field, at any
  depth (a typo such as `max_conections` or `storage.s3.secret_acess_key`),
  is `invalid_argument` naming it. A `POST` of an existing name is
  `conflict`; a `PUT` or `DELETE` of an unknown name is `not_found`.
- **Probe first.** A create or update first connects to the metastore or
  database from the coordinator, for at most 10 s, also as a dry run. If that
  fails the call is `invalid_argument`, hint
  `the coordinator could not connect: <error>`, and nothing changes.
- **Then apply.** The spec is stored (the catalog `generation` goes up by
  one), installed on the coordinator, and pushed to every live worker,
  5 s each. `result` is `{name, generation, workers: [{worker_id, synced,
  error?, failed_catalogs?}]}`. A failed push is not an error: the worker
  pulls the set on its next heartbeat, and the envelope `warning` names it.
  A push can also time out while that worker is busy building catalogs from
  a pull; it then reports `synced: false` and the heartbeat repairs it.
  `failed_catalogs` lists catalogs a worker received but could not connect
  to; it retries them (at most every 30 s). A `PUT` of the spec already
  stored and served (a `GET` body sent back unchanged) answers
  `changed: false`, with no generation bump and no push.
- **Secrets are redacted.** `password`, `secret_access_key`,
  `service_account_path` and the password in `connection_url` (userinfo or
  a `password` parameter, also with a percent-encoded key) read `"<redacted>"` in every answer, MCP result and
  audit entry. In a `PUT`, a field left as `"<redacted>"` keeps the stored
  secret, so you can send back the body of a `GET`. If the `PUT` changes
  where that secret is sent (the `connection_url` host, port, database, user
  or parameters, the `metastore_uri`, a storage endpoint, region or bucket),
  send the secret again: a field left as `"<redacted>"` is then
  `invalid_argument`, hint `send the secret again when you change where it is
  sent`. A literal `"<redacted>"` is never stored as a secret.
- Updating a catalog that came from the config (`from_config: true`) makes
  it a runtime catalog; the preview warns that the config file no longer
  manages it. Dropping the default catalog is allowed, with a warning that
  unqualified table names then fail.
- Running queries keep the catalogs they were planned with; a distributed
  query that scans a catalog its workers can't match at the planned version
  fails instead of mixing. Each statement pins the catalogs and connectors
  together when it starts, and a change swaps them, with the new catalog
  generation, as one step. Every distributed task carries the version it was
  planned at: the coordinator epoch and generation, a fingerprint of each
  catalog's spec, and the default catalog and schema (unqualified table names
  resolve in those, not in the worker's current defaults). A task checks only
  the catalogs it scans, so a change to another catalog never fails it. A
  worker whose copy of a scanned catalog has another fingerprint pulls the
  coordinator's set once; if it still differs (the worker is already past
  that version, or the pull fails), the task fails with `catalog '<name>' on
  worker <id> is not the version the query was planned with (worker at
  generation N, query planned at M); retry the query`. Retrying the query
  plans it again at the current version.

```bash
curl -s -H "$H" -X POST "$B/catalog-configs?dry_run=true" \
  -H 'Content-Type: application/json' \
  -d '{"name":"pg2","type":"postgresql",
       "connection_url":"postgresql://arneb:…@db.internal:5432/arneb",
       "default_schema":"public"}'
# {"dry_run":true,"action":"catalog.create","target":"pg2",
#  "summary":"adds postgresql catalog \"pg2\" (the coordinator connected to it) and pushes it to 2 live workers; queries can use it as soon as this call returns",
#  "changed":true,"warning":null}
```

Catalog definitions carry credentials to the workers over the cluster RPC
port. Set [`[cluster] secret` and `[cluster.tls]`](/guide/configuration#cluster-security)
when they do.

#### Settings

| Method and path | Privilege | Description |
|---|---|---|
| `GET /api/v2/settings` | observe | `{slow_query_threshold_ms, source}`; `source` is `config` or `state`. |
| `PATCH /api/v2/settings` | manage | Action `settings.update`; body `{"slow_query_threshold_ms"}`, `0` turns the slow-query log off. |

A stored value wins over `[observability]` and
`ARNEB_SLOW_QUERY_THRESHOLD_MS` at the next start, with a WARN. The
admission limits stay at [`/api/v2/admission`](#admission-limits).

#### Re-seed

`POST /api/v2/state/reseed` (manage, action `state.reseed`, target `state`)
makes the state what a first start of the config file would make it. It
reloads the config file the server was started with (`--config`, or
`./arneb.toml` when present), with `ARNEB_*` overrides, and replaces:

- the catalogs (runtime-created catalogs are removed);
- the access rules (no `rules_file` means no rules);
- the stored settings, which are cleared, so the config's admission limits
  and slow-query threshold apply;
- the config users, as `--reseed-state` does; the tombstones are cleared.

Runtime-created users, tokens (except those user seeding revokes), worker
cordons and the audit log are kept. Preview it first: the dry run lists the
catalogs it adds, changes and removes, whether the rules change and the
settings it resets. A config file that fails to load is `invalid_argument`
with the loader's first line. A re-seed that would remove your own manage
privilege, or delete your own user, is `conflict`. The config's `[auth]
type` must still be `"password"`.

The catalogs, rules, settings and users are replaced in one atomic write
of the state file: a failed write is `internal` and changes nothing, and a
crash leaves either the old state or the new one. Like every manage
action, its `state.reseed` intent (names only) is synced to the audit log
with outcome `pending` before the write, and the completion replaces it; a
re-seed interrupted by a crash is reported at the next start and recorded
as `interrupted`: check the state with the dry run.

### Audit log

Under `[auth] type = "password"`, these actions are recorded in a durable
audit log. Each action writes an intent entry (outcome `pending`) before it
is applied and a completion entry after it, both synced to disk before the
response returns:

- issuing and revoking API tokens (`token.issue`, `token.revoke`), whether
  they succeed or fail;
- the manage actions, except dry runs;
- cancelling another user's query (`query.cancel`); its `parameters` hold
  the query's `owner` and, when it has any, its client `tags` (such as
  `{"agent": "claude-code"}`);
- agent statements (`statement.run`), when
  [`[agent_api] audit_statements`](/guide/configuration#agent-guardrails)
  covers them. The `target` is the statement id; `parameters` hold the `sql`,
  the requested `catalog` and `schema`, the `tags` and, once finished, the
  `rows`. Their completion is written right after the statement ends, not
  before the response.

A refused request (no credentials, no privilege, a malformed body or token
id) is not recorded. If the intent cannot be written, the action is refused
with `audit_unavailable` before anything is applied (and, when the log
reopens at once, its intent is closed with outcome
`{"error": "audit_unavailable"}`). If only the completion
fails, it is logged in full at ERROR on `arneb::audit`, the intent stays
`pending`, and audited actions are refused with `audit_unavailable` until
the log can be written again. Retention is set by
[`[audit]`](/guide/configuration#audit-log).

```bash
curl -s -H "$H" "$B/audit?limit=2&action=token.issue"
```

```json
{"entries":[
  {"seq":42,"time_ms":1767000000000,"user":"alice","via":"basic",
   "action":"token.issue","target":"0123456789abcdef","intent_seq":41,
   "parameters":{"name":"ci","expires_ms":null},"outcome":"ok"},
  {"seq":40,"time_ms":1766990000000,"user":"bob","via":"token",
   "action":"token.issue","target":"","intent_seq":39,
   "parameters":{"name":null,"expires_ms":null},"outcome":{"error":"invalid_argument"}}],
 "next_cursor":40,"truncated":true,"persistent":true,"writable":true,"scope":"all"}
```

- `seq` increases with every entry, across restarts; a failed write, or a
  completed intent that is no longer listed, leaves a gap. After a crash, a seq that appears only in an ERROR line may be
  reused. `time_ms` is milliseconds since the Unix epoch.
- `via` is how the user authenticated: `token`, `session`, `basic` or `oauth` (an OAuth access token on `/mcp`).
- `target` names what the action acted on. A token is named by its 16-hex
  id only; the token itself is never recorded.
- `outcome` is `"ok"`, or `{"error": "<code>"}` with the
  [error code](#errors) the call returned. A completion entry carries
  `intent_seq`, the `seq` of its intent; a completed intent is dropped from
  the listing, so each finished action shows once. `"pending"` marks an
  intent whose action is in progress (or whose completion is waiting for the
  log to become writable again; such a completion's `time_ms` is when it was
  finally written, not when the action finished), and `"interrupted"` an
  action that may or may not have been applied: one that panicked, a cancel
  whose kill ended without an outcome, or (the entry written at startup) an
  intent that never completed.
- `persistent` is `false` when the log is in memory (no `[state] path`), and
  `writable` is `false` while audited actions are refused with
  `audit_unavailable`.

Parameters, all optional:

| Parameter | Meaning |
|---|---|
| `limit` | Most entries to return; default `50`, at most `500`. A larger value is `invalid_argument`. |
| `cursor` | The previous page's `next_cursor`: continue with older entries. |
| `user` | Only this user's entries (exact match). |
| `action` | Only this action's entries (exact match), for example `token.revoke`. |

A read examines at most 10,000 entries. A filtered page (by `user`, by
`action`, or a non-manager's own entries) that runs out of that budget ends
early with `truncated: true` and a `next_cursor`, possibly with fewer than
`limit` entries or none; keep following `next_cursor` until `truncated` is
`false`.

Reading the log needs the observe privilege: with a `system_information`
section in the [access rules](/guide/access-control), only users it allows
`read` (or managers) may read it. A caller with the manage privilege reads
the whole log (`"scope": "all"`); anyone else reads only the entries of
their own actions (`"scope": "own"`), so a `user` filter naming another
user returns no entries.

## Security notes

- **Revocation does not cascade.** Revoking a token does not revoke tokens
  that were minted with it. Revoke those by id too.
- **Timing can hint at a token count.** A pgwire SCRAM exchange tries the
  password and each live token, so its timing can reveal roughly how many
  tokens a user has. It does not reveal any secret.
- **Token-shaped config passwords.** A password in `[[auth.users]]` that
  looks like a token (`arneb_` plus 16 hex, `_`, 43 base64url characters)
  works on pgwire but not as Trino Basic, which treats token-shaped
  passwords as tokens. Do not choose such a password.
- **No login lockout.** Repeated wrong passwords are not locked out.
  Concurrent PBKDF2 work is bounded by one process-wide limiter shared by
  password checks (Web, Trino and Flight SQL) and token issuance. Each
  listener and token issuance have separate bounded queues. A burst on
  one listener can slow uncached checks on the others without filling their
  queues. Use long passwords or tokens and rate-limit at your proxy.
- **Plaintext tokens** appear only in the issue response. The server never
  logs them.
- **The Web port is plain HTTP.** Terminate TLS in front of it when it
  leaves the host.
