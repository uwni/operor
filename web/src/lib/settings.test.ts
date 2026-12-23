import { describe, expect, test } from "vitest";
import { configFromDraft, createUserDraft, draftEquals, draftFromConfig, generateUserToken } from "./settings";

describe("settings draft conversion", () => {
  test("empty config maps to blank optional fields and round-trips to defaults", () => {
    const draft = draftFromConfig({});
    expect(draft.api_host).toBe("");
    expect(draft.idle_timeout).toBe("");
    const result = configFromDraft(draft);
    expect(result).toEqual({
      config: {
        runtime_dir: null,
        state_dir: null,
        backup_dir: null,
        recipe_dir: null,
        adapter_dir: null,
        visa_lib: null,
        operord: { idle_timeout: null },
        web: { port: null, trusted_user_header: null, users: [] },
        api: { host: "127.0.0.1" },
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
    }))).toBe(true);

    const ok = configFromDraft(draft);
    expect("config" in ok).toBe(true);

    expect(configFromDraft({ ...draft, web_port: "99999" })).toHaveProperty("error");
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
