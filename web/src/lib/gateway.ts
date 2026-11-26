// What the page needs from `operor web` before it talks to operord: the
// token and `/api/info` (src/web/Gateway.zig).

/** What `/api/info` returns. */
export interface GatewayInfo {
  /** Version of operor, which serves the page. */
  version: string;
  /** Protocol version the page's `hello` uses. */
  protocol: number;
  /** Where `operor web` runs; choosing files starts here. */
  cwd: string;
  /** What ends the name of a panel file, as the gateway lists, reads and writes them (src/web/Gateway/files.zig). */
  panel_suffix: string;
  /** Formats of the diagnostic messages, by kind (src/diagnostic_messages.zon). */
  diagnostics: Record<string, string>;
  /** Formats of the parts of a diagnostic's line around its message (src/diagnostic_line.zon). */
  diagnostic_line: Record<string, string>;
  /** Formats of the lines of a run's events, as `operor run` prints them (src/run_messages.zon). */
  messages: Record<string, string>;
  /** What instrument errors mean, by error name (`error_descriptions` in src/executor/InstrumentSession.zig). */
  instrument_errors: Record<string, string>;
}

const tokenKey = "operor-web-token";

/**
 * The token `operor web` printed. It comes in the address's fragment, which
 * browsers never send to a server; the page keeps it in `localStorage`,
 * which belongs to this origin alone, and takes it off the address bar.
 */
export function readToken(): string | null {
  // The gateway decides what a valid token is.
  const match = /^#token=([0-9a-f]+)$/.exec(location.hash);
  if (match?.[1]) {
    try {
      localStorage.setItem(tokenKey, match[1]);
    } catch {
      // Storage may be off; the token still works for this page.
    }
    history.replaceState(null, "", `${location.pathname}${location.search}#/`);
    return match[1];
  }
  try {
    return localStorage.getItem(tokenKey);
  } catch {
    return null;
  }
}

/** Forgets a token that `operor web` no longer accepts, e.g. after a restart. */
export function forgetToken(): void {
  try {
    localStorage.removeItem(tokenKey);
  } catch {
    // Nothing kept.
  }
}

/** `/api/info`, or "unauthorized" when the token is wrong. */
export async function fetchInfo(token: string): Promise<GatewayInfo | "unauthorized"> {
  const response = await fetch("/api/info", {
    headers: { authorization: `Bearer ${token}` },
    cache: "no-store",
  });
  if (response.status === 401) return "unauthorized";
  if (!response.ok) throw new Error(`/api/info answered ${response.status}`);
  return (await response.json()) as GatewayInfo;
}

/** Where the page's WebSocket to operord goes. */
export function rpcUrl(token: string): string {
  return `ws://${location.host}/rpc?token=${token}`;
}

/** Where the WebSocket to the REPL that `operor web` runs for the page goes. */
export function replUrl(token: string): string {
  return `ws://${location.host}/repl?token=${token}`;
}

/** A directory as `GET /api/files` lists it: subdirectories first, then recipes and panel files, each by name. */
export interface Listing {
  dir: string;
  /** Null at the root. */
  parent: string | null;
  /** `kind` is what the gateway takes the file for (`kind` in src/web/Gateway/files.zig); null for directories. */
  entries: { name: string; directory: boolean; kind: "recipe" | "panel" | null }[];
}

/** Why `operor web` could not list, read or write a file, in its words. */
export class FileFailure extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
    this.name = "FileFailure";
  }
}

async function fileRequest(token: string, path: string, init: { method?: string; body?: string } = {}): Promise<Response> {
  const headers: Record<string, string> = { authorization: `Bearer ${token}` };
  if (init.body !== undefined) headers["content-type"] = "text/plain; charset=utf-8";
  const response = await fetch(path, { ...init, headers, cache: "no-store" });
  if (!response.ok) throw new FileFailure(response.status, (await response.text()).trim() || `${path} answered ${response.status}`);
  return response;
}

export async function listFiles(token: string, dir: string): Promise<Listing> {
  return (await (await fileRequest(token, `/api/files?dir=${encodeURIComponent(dir)}`)).json()) as Listing;
}

export async function readFile(token: string, path: string): Promise<string> {
  return (await fileRequest(token, `/api/file?path=${encodeURIComponent(path)}`)).text();
}

/** Replaces the file at `path` with `text`, or creates it. */
export async function writeFile(token: string, path: string, text: string): Promise<void> {
  await fileRequest(token, `/api/file?path=${encodeURIComponent(path)}`, { method: "PUT", body: text });
}
