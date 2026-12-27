/**
 * The worked session of docs/guide/http-api.md, through the typed client,
 * against a real `arneb serve` with password auth.
 *
 * Needs the server binary: ARNEB_BIN, or target/release/arneb or
 * target/debug/arneb in the repository. Skipped when there is none, unless
 * ARNEB_REQUIRE_REMOTE_TESTS=1 (CI), which makes a missing binary a failure.
 */
import { spawn, spawnSync, type ChildProcess } from "node:child_process";
import { accessSync, constants, mkdtempSync, openSync, readFileSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { after, before, test } from "node:test";
import assert from "node:assert/strict";

import {
  ArnebError,
  createArnebClient,
  releaseStatement,
  runStatement,
  unwrap,
  type ArnebClient,
  type StatementStatus,
} from "../src/index.ts";

const REPO = resolve(import.meta.dirname, "../../..");
const PASSWORD = "ts-client-test-password";
const ROWS = 3000;

function binary(): string | undefined {
  const candidates = [
    process.env.ARNEB_BIN,
    join(REPO, "target/release/arneb"),
    join(REPO, "target/debug/arneb"),
  ];
  for (const candidate of candidates) {
    if (!candidate) continue;
    try {
      accessSync(candidate, constants.X_OK);
      return resolve(candidate);
    } catch {
      // try the next one
    }
  }
  if (process.env.ARNEB_REQUIRE_REMOTE_TESTS === "1") {
    throw new Error("no arneb server binary: set ARNEB_BIN or build target/*/arneb");
  }
  return undefined;
}

async function freePort(): Promise<number> {
  return new Promise((ok, fail) => {
    const server = createServer();
    server.once("error", fail);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      const port = typeof address === "object" && address !== null ? address.port : 0;
      server.close(() => ok(port));
    });
  });
}

/** A port P with P and P + 1000 free (pgwire and the Web port). */
async function freePortPair(): Promise<number> {
  // macOS hands out ports in order, so 1,000 in a row can be too high.
  for (let i = 0; i < 5_000; i++) {
    const port = await freePort();
    if (port + 1000 > 65535) continue;
    const taken = await new Promise<boolean>((ok) => {
      const probe = createServer();
      probe.once("error", () => ok(true));
      probe.listen(port + 1000, "127.0.0.1", () => probe.close(() => ok(false)));
    });
    if (!taken) return port;
  }
  throw new Error("no free port pair");
}

const bin = binary();
let server: ChildProcess | undefined;
let work = "";
let webUrl = "";
let token = "";

before(async () => {
  if (bin === undefined) return;
  work = mkdtempSync(join(tmpdir(), "arneb-ts-"));
  const lines = ["l_orderkey,l_returnflag,l_quantity,l_comment"];
  for (let i = 0; i < ROWS; i++) {
    lines.push(`${i},${"ANR"[i % 3]},${i % 50},${"-".repeat(200)}`);
  }
  const lineitem = join(work, "lineitem.csv");
  writeFileSync(lineitem, lines.join("\n") + "\n");
  const hashed = spawnSync(bin, ["hash-password"], { input: PASSWORD, encoding: "utf8" });
  assert.equal(hashed.status, 0, hashed.stderr);
  const port = await freePortPair();
  const rpcPort = await freePortPair();
  const config = join(work, "arneb.toml");
  writeFileSync(
    config,
    `bind_address = "127.0.0.1"
port = ${port}

[[tables]]
name = "lineitem"
path = "${lineitem}"
format = "csv"
schema = [
    { name = "l_orderkey", type = "int64" },
    { name = "l_returnflag", type = "utf8" },
    { name = "l_quantity", type = "int64" },
    { name = "l_comment", type = "utf8" },
]

[auth]
type = "password"

[[auth.users]]
name = "alice"
password_hash = "${hashed.stdout.trim()}"

[cluster]
rpc_port = ${rpcPort}
`,
  );
  const log = openSync(join(work, "server.log"), "w");
  server = spawn(bin, ["serve", "--config", config, "--no-trino"], {
    cwd: work,
    stdio: ["ignore", log, log],
  });
  webUrl = `http://127.0.0.1:${port + 1000}`;
  const deadline = Date.now() + 60_000;
  for (;;) {
    try {
      const health = await fetch(`${webUrl}/api/v2/health`);
      if (health.ok) break;
    } catch {
      // not up yet
    }
    if (server.exitCode !== null || Date.now() > deadline) {
      throw new Error(
        `the server did not start:\n${readFileSync(join(work, "server.log"), "utf8")}`,
      );
    }
    await new Promise((r) => setTimeout(r, 200));
  }
  // Sign in, then mint an API token with the session.
  const anonymous = createArnebClient({ baseUrl: webUrl });
  const session = unwrap(
    await anonymous.POST("/api/v2/sessions", { body: { user: "alice", password: PASSWORD } }),
  );
  const withSession = createArnebClient({ baseUrl: webUrl, token: session.token });
  token = unwrap(await withSession.POST("/api/v2/tokens", { body: { name: "ts-client" } })).token;
});

after(() => {
  server?.kill();
});

const skip = bin === undefined ? "no arneb server binary (set ARNEB_BIN)" : false;

function client(): ArnebClient {
  return createArnebClient({ baseUrl: `${webUrl}/api/v2`, token });
}

test("discovery: list and describe the table", { skip }, async () => {
  const c = client();
  const tables = unwrap(
    await c.GET("/api/v2/catalogs/{catalog}/schemas/{schema}/tables", {
      params: { path: { catalog: "file", schema: "default" }, query: { prefix: "line" } },
    }),
  );
  assert.deepEqual(
    tables.items.map((t) => t.name),
    ["lineitem"],
  );
  const described = unwrap(
    await c.GET("/api/v2/catalogs/{catalog}/schemas/{schema}/tables/{table}", {
      params: { path: { catalog: "file", schema: "default", table: "lineitem" } },
    }),
  );
  assert.deepEqual(
    described.columns.map((col) => col.name),
    ["l_orderkey", "l_returnflag", "l_quantity", "l_comment"],
  );
});

test("submit, poll and fetch pages by hand", { skip }, async () => {
  const c = client();
  const submitted = await c.POST("/api/v2/statements", {
    params: { query: { wait_ms: 2000 } },
    body: { sql: "SELECT l_returnflag, count(*) FROM file.default.lineitem GROUP BY 1 ORDER BY 1" },
  });
  assert.equal(submitted.response.status, 201);
  let status: StatementStatus = unwrap(submitted);
  assert.equal(submitted.response.headers.get("Location"), `/api/v2/statements/${status.id}`);
  const path = { id: status.id };
  while (status.state === "queued" || status.state === "running") {
    status = unwrap(
      await c.GET("/api/v2/statements/{id}", { params: { path, query: { wait_ms: 10000 } } }),
    );
  }
  assert.equal(status.state, "finished");
  const page = unwrap(
    await c.GET("/api/v2/statements/{id}/results", {
      params: { path, query: { cursor: 0, max_bytes: 65536 } },
    }),
  );
  assert.deepEqual(page.rows, [
    ["A", 1000],
    ["N", 1000],
    ["R", 1000],
  ]);
  assert.equal(page.next_cursor, null);
  // Done with it: release it.
  const released = await releaseStatement(c, status.id);
  assert.equal(released.first_page, null);
  const gone = await c.GET("/api/v2/statements/{id}", { params: { path } });
  assert.throws(
    () => unwrap(gone),
    (e: unknown) => e instanceof ArnebError && e.code === "not_found",
  );
});

test("runStatement fetches every page", { skip }, async () => {
  const seen: string[] = [];
  const result = await runStatement(
    client(),
    {
      sql: "SELECT l_orderkey, l_comment FROM lineitem ORDER BY l_orderkey",
      catalog: "file",
      schema: "default",
      max_rows: ROWS,
    },
    { maxBytes: 65536, onStatus: (s) => seen.push(s.state) },
  );
  assert.equal(result.status.state, "finished");
  assert.equal(result.status.truncated, false);
  assert.deepEqual(
    result.columns.map((col) => col.name),
    ["l_orderkey", "l_comment"],
  );
  assert.equal(result.rows.length, ROWS);
  assert.deepEqual(
    result.rows.map((r) => r[0]),
    Array.from({ length: ROWS }, (_, i) => i),
  );
  assert.equal(seen.at(-1), "finished");
});

test("cancel a statement (changed your mind)", { skip }, async () => {
  const c = client();
  const status = unwrap(
    await c.POST("/api/v2/statements", {
      params: { query: { wait_ms: 0 } },
      body: {
        sql: "SELECT count(*) FROM lineitem a CROSS JOIN lineitem b CROSS JOIN lineitem c",
        catalog: "file",
        schema: "default",
      },
    }),
  );
  const cancelled = await releaseStatement(c, status.id);
  // Cancelled while it ran, or released if it had already ended.
  assert.ok(["cancelled", "finished", "failed"].includes(cancelled.state), cancelled.state);
  await releaseStatement(c, status.id).catch(() => undefined);
});

test("errors are typed", { skip }, async () => {
  const c = client();
  await assert.rejects(
    runStatement(c, "SELECT * FROM file.default.missing_table"),
    (e: unknown) => e instanceof ArnebError && e.code === "table_not_found" && e.status === null,
  );
  const unauthenticated = createArnebClient({
    baseUrl: webUrl,
    token: "arneb_0000000000000000_wrong",
  });
  await assert.rejects(
    runStatement(unauthenticated, "SELECT 1"),
    (e: unknown) => e instanceof ArnebError && e.status === 401 && e.code === "unauthenticated",
  );
});
