/**
 * Error mapping without a server: responses are served by a stub `fetch`.
 */
import { test } from "node:test";
import assert from "node:assert/strict";

import { ArnebError, createArnebClient, runStatement, unwrap } from "../src/index.ts";

function clientAnswering(response: () => Response) {
  return createArnebClient({
    baseUrl: "http://arneb.invalid",
    fetch: async () => response(),
  });
}

test("a non-JSON 502 becomes an ArnebError with its status", async () => {
  const c = clientAnswering(
    () =>
      new Response("<html><body>502 Bad Gateway</body></html>", {
        status: 502,
        statusText: "Bad Gateway",
        headers: { "Content-Type": "text/html" },
      }),
  );
  await assert.rejects(
    runStatement(c, "SELECT 1"),
    (e: unknown) =>
      e instanceof ArnebError &&
      e.status === 502 &&
      e.code === "http_error" &&
      e.message === "HTTP 502 Bad Gateway",
  );
});

test("an empty 503 becomes an ArnebError with its status", async () => {
  const c = clientAnswering(() => new Response(null, { status: 503 }));
  await assert.rejects(
    c.GET("/api/v2/catalogs").then(unwrap),
    (e: unknown) => e instanceof ArnebError && e.status === 503 && e.code === "http_error",
  );
});

test("JSON without the envelope becomes an ArnebError", async () => {
  const c = clientAnswering(
    () =>
      new Response(JSON.stringify({ message: "upstream timeout" }), {
        status: 504,
        headers: { "Content-Type": "application/json" },
      }),
  );
  await assert.rejects(
    c.GET("/api/v2/catalogs").then(unwrap),
    (e: unknown) => e instanceof ArnebError && e.status === 504 && e.code === "http_error",
  );
});

test("the error envelope keeps its code and hint", async () => {
  const c = clientAnswering(
    () =>
      new Response(
        JSON.stringify({ error: { code: "forbidden", message: "no", hint: "ask an admin" } }),
        { status: 403, headers: { "Content-Type": "application/json" } },
      ),
  );
  await assert.rejects(
    c.GET("/api/v2/catalogs").then(unwrap),
    (e: unknown) =>
      e instanceof ArnebError &&
      e.status === 403 &&
      e.code === "forbidden" &&
      e.hint === "ask an admin" &&
      e.message === "no",
  );
});
