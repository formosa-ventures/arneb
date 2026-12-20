/**
 * A typed client for Arneb's `/api/v2`.
 *
 * The types in `schema.d.ts` are generated from the OpenAPI document
 * (`docs/public/openapi.json`) by openapi-typescript; requests go through
 * openapi-fetch, so every path, parameter, body and response is checked by
 * the compiler. `runStatement` wraps the statement lifecycle: submit, poll,
 * fetch every page, release.
 */
import createClient, { type Client } from "openapi-fetch";
import type { components, paths } from "./schema.d.ts";

export type { components, paths } from "./schema.d.ts";
export type Schemas = components["schemas"];
export type StatementStatus = Schemas["StatementStatus"];
export type ResultPage = Schemas["ResultPage"];
export type SubmitRequest = Schemas["SubmitRequest"];
export type ArnebClient = Client<paths>;

export interface ClientOptions {
  /** The server's Web URL, such as `http://127.0.0.1:6432` (a trailing `/api/v2` is dropped). */
  baseUrl: string;
  /** An API token (`arneb_…`) or a session token (`arneb_s_…`), sent as a bearer token. */
  token?: string;
  /** Sent as `X-Arneb-User`; only read under `[auth] type = "none"`. */
  user?: string;
  /** A `fetch` to use instead of the global one. */
  fetch?: typeof globalThis.fetch;
}

/**
 * An `/api/v2` error: an HTTP error response, or a statement that failed or
 * was cancelled after it was accepted.
 */
export class ArnebError extends Error {
  /**
   * The API's error code, such as `table_not_found`; `http_error` when the
   * response had no error envelope (e.g. a proxy's HTML 502 or an empty 5xx).
   */
  readonly code: string;
  /** What to do next, when the server says. */
  readonly hint: string | null;
  /**
   * The HTTP status of an error response. `null` for a statement that failed
   * or was cancelled: its requests succeeded, the statement did not.
   */
  readonly status: number | null;

  constructor(
    status: number | null,
    error: { code: string; message: string; hint?: string | null },
  ) {
    super(error.message);
    this.name = "ArnebError";
    this.code = error.code;
    this.hint = error.hint ?? null;
    this.status = status;
  }
}

/** A client for one server. Paths are the document's, such as `/api/v2/statements`. */
export function createArnebClient(options: ClientOptions): ArnebClient {
  const baseUrl = options.baseUrl.replace(/\/+$/, "").replace(/\/api\/v2$/, "");
  const client = createClient<paths>(
    options.fetch === undefined ? { baseUrl } : { baseUrl, fetch: options.fetch },
  );
  const { token, user } = options;
  client.use({
    onRequest({ request }) {
      if (token !== undefined) request.headers.set("Authorization", `Bearer ${token}`);
      if (user !== undefined) request.headers.set("X-Arneb-User", user);
      return request;
    },
  });
  return client;
}

type Outcome<T> =
  | { data: T; error?: never; response: Response }
  | { data?: never; error: { error: Schemas["Error"] }; response: Response };

/**
 * The response body, or an `ArnebError` for an error response. A response
 * without the error envelope (openapi-fetch then gives its text, or `""`
 * when empty) becomes code `http_error` with the HTTP status.
 */
export function unwrap<T>(outcome: Outcome<T>): T {
  if (outcome.error !== undefined) {
    const { status, statusText } = outcome.response;
    const envelope: unknown = outcome.error;
    const error =
      typeof envelope === "object" && envelope !== null && "error" in envelope
        ? (envelope as { error: unknown }).error
        : undefined;
    if (
      typeof error === "object" &&
      error !== null &&
      typeof (error as { code?: unknown }).code === "string" &&
      typeof (error as { message?: unknown }).message === "string"
    ) {
      throw new ArnebError(status, error as Schemas["Error"]);
    }
    const message = `HTTP ${status}${statusText ? ` ${statusText}` : ""}`;
    throw new ArnebError(status, { code: "http_error", message });
  }
  return outcome.data;
}

const TERMINAL: ReadonlySet<Schemas["StatementState"]> = new Set([
  "finished",
  "failed",
  "cancelled",
]);

export interface RunOptions {
  /** How long each submit or poll waits for the statement (ms, default 1000). */
  waitMs?: number;
  /** Page size in bytes, at most the server's `max_page_bytes`. */
  maxBytes?: number;
  /** Called with each status, such as to show progress or keep the id. */
  onStatus?: (status: StatementStatus) => void;
}

export interface StatementResult {
  /** The final status; `first_page` holds the first page as the server sent it. */
  status: StatementStatus;
  columns: Schemas["ResultColumn"][];
  /** Every row, as Trino-encoded JSON values. */
  rows: unknown[][];
}

/**
 * Runs one statement: submits it, long-polls until it ends, fetches every
 * page and releases it on the server. A failed or cancelled statement throws
 * `ArnebError`; it is released either way.
 */
export async function runStatement(
  client: ArnebClient,
  statement: string | SubmitRequest,
  options: RunOptions = {},
): Promise<StatementResult> {
  const wait_ms = options.waitMs ?? 1000;
  const body = typeof statement === "string" ? { sql: statement } : statement;
  let status = unwrap(
    await client.POST("/api/v2/statements", { params: { query: { wait_ms } }, body }),
  );
  const path = { id: status.id };
  try {
    options.onStatus?.(status);
    while (!TERMINAL.has(status.state)) {
      status = unwrap(
        await client.GET("/api/v2/statements/{id}", { params: { path, query: { wait_ms } } }),
      );
      options.onStatus?.(status);
    }
    if (status.state !== "finished") {
      throw new ArnebError(
        null,
        status.error ?? { code: "cancelled", message: `the statement ${status.state}` },
      );
    }
    const rows: unknown[][] = [];
    let page: ResultPage | null = status.first_page;
    let cursor: number | null = 0;
    while (cursor !== null) {
      if (page === null) {
        const query: { cursor: number; max_bytes?: number } = { cursor };
        if (options.maxBytes !== undefined) query.max_bytes = options.maxBytes;
        page = unwrap(
          await client.GET("/api/v2/statements/{id}/results", { params: { path, query } }),
        );
      }
      rows.push(...page.rows);
      cursor = page.next_cursor;
      page = null;
    }
    return { status, columns: status.columns ?? [], rows };
  } finally {
    await releaseStatement(client, status.id).catch(() => undefined);
  }
}

/**
 * Cancels a queued or running statement, or releases one that has ended;
 * returns its status.
 */
export async function releaseStatement(client: ArnebClient, id: string): Promise<StatementStatus> {
  return unwrap(await client.DELETE("/api/v2/statements/{id}", { params: { path: { id } } }));
}
