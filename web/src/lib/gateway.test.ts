import { afterEach, describe, expect, it, vi } from "vitest";
import { fetchInfo, listFiles, readFile, readToken, replUrl, rpcUrl, writeFile } from "./gateway";
import { authScheme, params, paths, tokenFragment, tokenLength } from "./gateway.gen";

const validToken = "0123456789abcdef".repeat(tokenLength / 16);

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("gateway client", () => {
  it("reads an exact-length hex token from the generated fragment and strips it from the URL", () => {
    const storage = new Map<string, string>();
    const replaceState = vi.fn();
    vi.stubGlobal("location", { hash: `${tokenFragment}${validToken}`, pathname: "/", search: "", host: "127.0.0.1:7070" });
    vi.stubGlobal("history", { replaceState });
    vi.stubGlobal("localStorage", {
      getItem: (key: string) => storage.get(key) ?? null,
      setItem: (key: string, value: string) => storage.set(key, value),
      removeItem: (key: string) => storage.delete(key),
    });

    expect(readToken()).toBe(validToken);
    expect(replaceState).toHaveBeenCalledWith(null, "", "/#/");

    // Rejects wrong-length or non-hex fragments and falls back to stored token.
    vi.stubGlobal("location", { hash: `${tokenFragment}deadbeef`, pathname: "/", search: "", host: "127.0.0.1:7070" });
    expect(readToken()).toBe(validToken);
  });

  it("builds WebSocket URLs and HTTP requests from generated paths, params and auth scheme", async () => {
    vi.stubGlobal("location", { host: "127.0.0.1:7070" });
    expect(rpcUrl(validToken)).toBe(`ws://127.0.0.1:7070${paths.rpc}?${params.token}=${validToken}`);
    expect(replUrl(validToken)).toBe(`ws://127.0.0.1:7070${paths.repl}?${params.token}=${validToken}`);

    const calls: { url: string; init: RequestInit }[] = [];
    vi.stubGlobal("fetch", async (url: string, init: RequestInit) => {
      calls.push({ url, init });
      if (url === paths.info) return new Response(JSON.stringify({ version: "0.5.0" }), { status: 200 });
      if (url.startsWith(paths.files)) return new Response(JSON.stringify({ dir: "/a", parent: "/", entries: [] }), { status: 200 });
      return new Response("tasks: []\n", { status: 200 });
    });

    await fetchInfo(validToken);
    await listFiles(validToken, "/a b");
    expect(await readFile(validToken, "/a b/r.yaml")).toBe("tasks: []\n");
    await writeFile(validToken, "/a b/r.yaml", "tasks: []\n");

    expect(calls.map((c) => c.url)).toEqual([
      paths.info,
      `${paths.files}?${params.dir}=%2Fa%20b`,
      `${paths.file}?${params.path}=%2Fa%20b%2Fr.yaml`,
      `${paths.file}?${params.path}=%2Fa%20b%2Fr.yaml`,
    ]);
    for (const call of calls) {
      expect((call.init.headers as Record<string, string>).authorization).toBe(`${authScheme}${validToken}`);
    }
    expect(calls[3]!.init.method).toBe("PUT");
  });
});
