// What the page needs from `operor web` before it talks to operord: the
// token and `/api/info` (src/web/Gateway.zig). Paths, parameters, token format
// and response shapes are generated from src/web/api.zig in ./gateway.gen.
import { authScheme, exeName, params, paths, tokenFragment, tokenLength, type Entry, type FileKind, type GatewayInfo, type Listing } from "./gateway.gen";

export type { Entry, FileKind, GatewayInfo, Listing };

const tokenKey = `${exeName}-web-token`;
const tokenPattern = new RegExp(`^[0-9a-f]{${tokenLength}}$`);

/**
 * The token `operor web` printed. It comes in the address's fragment, which
 * browsers never send to a server; the page keeps it in `localStorage`,
 * which belongs to this origin alone, and takes it off the address bar.
 */
export function readToken(): string | null {
  if (location.hash.startsWith(tokenFragment)) {
    const candidate = location.hash.slice(tokenFragment.length);
    if (tokenPattern.test(candidate)) {
      try {
        localStorage.setItem(tokenKey, candidate);
      } catch {
        // Storage may be off; the token still works for this page.
      }
      history.replaceState(null, "", `${location.pathname}${location.search}#/`);
      return candidate;
    }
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
  const response = await fetch(paths.info, {
    headers: { authorization: `${authScheme}${token}` },
    cache: "no-store",
  });
  if (response.status === 401) return "unauthorized";
  if (!response.ok) throw new Error(`${paths.info} answered ${response.status}`);
  return (await response.json()) as GatewayInfo;
}

/** Where the page's WebSocket to operord goes. */
export function rpcUrl(token: string): string {
  return `ws://${location.host}${paths.rpc}?${params.token}=${token}`;
}

/** Where the WebSocket to the REPL that `operor web` runs for the page goes. */
export function replUrl(token: string): string {
  return `ws://${location.host}${paths.repl}?${params.token}=${token}`;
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
  const headers: Record<string, string> = { authorization: `${authScheme}${token}` };
  if (init.body !== undefined) headers["content-type"] = "text/plain; charset=utf-8";
  const response = await fetch(path, { ...init, headers, cache: "no-store" });
  if (!response.ok) throw new FileFailure(response.status, (await response.text()).trim() || `${path} answered ${response.status}`);
  return response;
}

export async function listFiles(token: string, dir: string): Promise<Listing> {
  return (await (await fileRequest(token, `${paths.files}?${params.dir}=${encodeURIComponent(dir)}`)).json()) as Listing;
}

export async function readFile(token: string, path: string): Promise<string> {
  return (await fileRequest(token, `${paths.file}?${params.path}=${encodeURIComponent(path)}`)).text();
}

/** Replaces the file at `path` with `text`, or creates it. */
export async function writeFile(token: string, path: string, text: string): Promise<void> {
  await fileRequest(token, `${paths.file}?${params.path}=${encodeURIComponent(path)}`, { method: "PUT", body: text });
}
