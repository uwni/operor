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
  /** Formats of the diagnostic messages, by kind (src/diagnostic_messages.zon). */
  diagnostics: Record<string, string>;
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
