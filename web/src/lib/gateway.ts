// What the page needs from `operor web` before it talks to operord: the
// token and `/api/info` (src/web/Gateway.zig). Paths, parameters, token format
// and response shapes are generated from src/web/api.zig in ./gateway.gen.
import {
  authScheme,
  exeName,
  params,
  paths,
  tokenFragment,
  type Entry,
  type FileKind,
  type GatewayInfo,
  type Listing,
  type SettingsConfig,
  type SettingsDatabase,
  type SettingsResponse,
  type SettingsRole,
  type SettingsWebUser,
  type SettingsWriteRequest,
} from "./gateway.gen";

export type {
  Entry,
  FileKind,
  GatewayInfo,
  Listing,
  SettingsConfig,
  SettingsDatabase,
  SettingsResponse,
  SettingsRole,
  SettingsWebUser,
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

/** `/api/info`, or "unauthorized" when the token (or reverse-proxy auth) is rejected. */
export async function fetchInfo(token: string | null): Promise<GatewayInfo | "unauthorized"> {
  const headers: Record<string, string> = {};
  if (token !== null && token !== "") headers.authorization = `${authScheme}${token}`;
  const response = await fetch(paths.info, {
    headers,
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

async function fileRequest(token: string, path: string, init: { method?: string; body?: string } = {}): Promise<Response> {
  const headers: Record<string, string> = {};
  if (token !== "") headers.authorization = `${authScheme}${token}`;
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

/** Reads the active `config.toml` settings and raw TOML from `operor web`. */
export async function fetchSettings(token: string): Promise<SettingsResponse> {
  return (await (await fileRequest(token, paths.settings)).json()) as SettingsResponse;
}

/** Validates and saves settings (`raw` TOML or structured `config`) to `config.toml`. */
export async function saveSettings(token: string, payload: SettingsWriteRequest): Promise<SettingsResponse> {
  const headers: Record<string, string> = { "content-type": "application/json" };
  if (token !== "") headers.authorization = `${authScheme}${token}`;
  const response = await fetch(paths.settings, {
    method: "PUT",
    headers,
    body: JSON.stringify(payload),
    cache: "no-store",
  });
  if (!response.ok) throw new FileFailure(response.status, (await response.text()).trim() || `${paths.settings} answered ${response.status}`);
  return (await response.json()) as SettingsResponse;
}

/** Downloads a ZIP bundle of all artifacts, snapshots, and logs for an ended run. */
export async function downloadRunArchive(token: string, runId: string): Promise<void> {
  const url = `${paths.run_archive}?${params.run}=${encodeURIComponent(runId)}`;
  const response = await fileRequest(token, url);
  const blob = await response.blob();
  const objectUrl = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = objectUrl;
  link.download = `${runId}.zip`;
  link.click();
  setTimeout(() => URL.revokeObjectURL(objectUrl));
}
