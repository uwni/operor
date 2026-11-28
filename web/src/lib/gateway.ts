// HTTP and WebSocket helpers for `operor web` (src/web/Gateway.zig): token
// handling, `/api/info`, `/api/files`, `/api/file`, `/api/settings`,
// `/api/run-archive`, `/rpc`, and `/repl`. Paths, parameters, token format and
// response shapes are generated from src/web/api.zig in ./gateway.gen.
import { downloadBlob } from "./files";
import {
  authScheme,
  exeName,
  params,
  paths,
  tokenFragment,
  type Entry,
  type GatewayInfo,
  type Listing,
  type SettingsConfig,
  type SettingsResponse,
  type SettingsRole,
  type SettingsWriteRequest,
} from "./gateway.gen";

export type {
  Entry,
  GatewayInfo,
  Listing,
  SettingsConfig,
  SettingsResponse,
  SettingsRole,
  SettingsWriteRequest,
};

const tokenKey = `${exeName}-web-token`;
/** Accepts both the 64-hex random token and configured `[[web.users]]` tokens (≥16 URL-safe chars). */
const tokenPattern = /^[A-Za-z0-9._~-]{16,}$/;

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

function authHeaders(token: string | null, contentType?: string): Record<string, string> {
  const headers: Record<string, string> = {};
  if (token !== null && token !== "") headers.authorization = `${authScheme}${token}`;
  if (contentType !== undefined) headers["content-type"] = contentType;
  return headers;
}

/** `/api/info`, or "unauthorized" when the token (or reverse-proxy auth) is rejected. */
export async function fetchInfo(token: string | null): Promise<GatewayInfo | "unauthorized"> {
  const response = await fetch(paths.info, {
    headers: authHeaders(token),
    cache: "no-store",
  });
  if (response.status === 401) return "unauthorized";
  if (!response.ok) throw new Error(`${paths.info} answered ${response.status}`);
  return (await response.json()) as GatewayInfo;
}

function wsUrl(path: string, token: string): string {
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  const query = token === "" ? "" : `?${params.token}=${encodeURIComponent(token)}`;
  return `${proto}//${location.host}${path}${query}`;
}

/** Where the page's WebSocket to operord goes. */
export function rpcUrl(token: string): string {
  return wsUrl(paths.rpc, token);
}

/** Where the WebSocket to the REPL that `operor web` runs for the page goes. */
export function replUrl(token: string): string {
  return wsUrl(paths.repl, token);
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

async function gatewayRequest(
  token: string,
  path: string,
  init: { method?: string; body?: string; contentType?: string } = {},
): Promise<Response> {
  const contentType = init.contentType ?? (init.body !== undefined ? "text/plain; charset=utf-8" : undefined);
  const response = await fetch(path, {
    method: init.method,
    body: init.body,
    headers: authHeaders(token, contentType),
    cache: "no-store",
  });
  if (!response.ok) throw new FileFailure(response.status, (await response.text()).trim() || `${path} answered ${response.status}`);
  return response;
}

export async function listFiles(token: string, dir: string): Promise<Listing> {
  return (await (await gatewayRequest(token, `${paths.files}?${params.dir}=${encodeURIComponent(dir)}`)).json()) as Listing;
}

export async function readFile(token: string, path: string): Promise<string> {
  return (await gatewayRequest(token, `${paths.file}?${params.path}=${encodeURIComponent(path)}`)).text();
}

/** Replaces the file at `path` with `text`, or creates it. */
export async function writeFile(token: string, path: string, text: string): Promise<void> {
  await gatewayRequest(token, `${paths.file}?${params.path}=${encodeURIComponent(path)}`, { method: "PUT", body: text });
}

/** Reads the active `config.toml` settings and raw TOML from `operor web`. */
export async function fetchSettings(token: string): Promise<SettingsResponse> {
  return (await (await gatewayRequest(token, paths.settings)).json()) as SettingsResponse;
}

/** Validates and saves settings (`raw` TOML or structured `config`) to `config.toml`. */
export async function saveSettings(token: string, payload: SettingsWriteRequest): Promise<SettingsResponse> {
  const response = await gatewayRequest(token, paths.settings, {
    method: "PUT",
    body: JSON.stringify(payload),
    contentType: "application/json",
  });
  return (await response.json()) as SettingsResponse;
}

/** Downloads a ZIP bundle of all artifacts, snapshots, and logs for an ended run. */
export async function downloadRunArchive(token: string, runId: string): Promise<void> {
  const url = `${paths.run_archive}?${params.run}=${encodeURIComponent(runId)}`;
  const response = await gatewayRequest(token, url);
  downloadBlob(`${runId}.zip`, await response.blob());
}
