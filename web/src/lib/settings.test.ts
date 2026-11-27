import { describe, expect, test } from "vitest";
import { configFromDraft, createUserDraft, draftEquals, draftFromConfig, generateUserToken } from "./settings";

describe("settings draft conversion", () => {
  test("empty config maps to blank optional fields and round-trips to defaults", () => {
    const draft = draftFromConfig({});
    expect(draft.api_host).toBe("");
    expect(draft.db_enabled).toBe(false);
    expect(draft.idle_timeout).toBe("");
    const result = configFromDraft(draft);
    expect(result).toEqual({
      config: {
        runtime_dir: null,
        state_dir: null,
        recipe_dir: null,
        adapter_dir: null,
        visa_lib: null,
        operord: { idle_timeout: null },
        web: { port: null, trusted_user_header: null, users: [] },
        api: { host: "127.0.0.1" },
        database: null,
      },
    });
  });

  test("populated config round-trips cleanly and validates integer ranges", () => {
    const draft = draftFromConfig({
      adapter_dir: "/lab/adapters",
      operord: { idle_timeout: 600 },
      web: {
        port: 7070,
        trusted_user_header: "X-Auth-User",
        users: [{ user: "alice", token: "alice-secret-token-1234", role: "admin" }],
      },
      api: { host: "0.0.0.0" },
      database: {
        url: "postgresql://operor:pw@db:5432/meas",
        pool_size: 8,
        meta_schema: "lab_meta",
        data_schema: "lab_runs",
      },
    });
    expect(draftEquals(draft, draftFromConfig({
      adapter_dir: "/lab/adapters",
      operord: { idle_timeout: 600 },
      web: {
        port: 7070,
        trusted_user_header: "X-Auth-User",
        users: [{ user: "alice", token: "alice-secret-token-1234", role: "admin" }],
      },
      api: { host: "0.0.0.0" },
      database: {
        url: "postgresql://operor:pw@db:5432/meas",
        pool_size: 8,
        meta_schema: "lab_meta",
        data_schema: "lab_runs",
      },
    }))).toBe(true);

    const ok = configFromDraft(draft);
    expect("config" in ok).toBe(true);
    if ("config" in ok) {
      expect(ok.config.database).toEqual({
        url: "postgresql://operor:pw@db:5432/meas",
        pool_size: 8,
        meta_schema: "lab_meta",
        data_schema: "lab_runs",
      });
    }

    expect(configFromDraft({ ...draft, web_port: "99999" })).toHaveProperty("error");
    expect(configFromDraft({ ...draft, db_pool_size: "0" })).toHaveProperty("error");
    expect(configFromDraft({ ...draft, idle_timeout: "-1" })).toHaveProperty("error");
  });

  test("generateUserToken produces a valid URL-safe token of at least 16 chars", () => {
    const token = generateUserToken();
    expect(token).toMatch(/^[A-Za-z0-9._~-]{16,}$/);
    const user = createUserDraft({ user: "bob" });
    expect(user.role).toBe("user");
    expect(user.token.length).toBeGreaterThanOrEqual(16);
  });
});
