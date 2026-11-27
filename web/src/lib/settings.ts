import type { SettingsConfig, SettingsRole } from "./gateway";

export interface WebUserDraft {
  id: number;
  user: string;
  token: string;
  role: SettingsRole;
}

export interface SettingsDraft {
  runtime_dir: string;
  state_dir: string;
  recipe_dir: string;
  adapter_dir: string;
  visa_lib: string;
  idle_timeout: string;
  api_host: string;
  web_port: string;
  trusted_user_header: string;
  web_users: WebUserDraft[];
  db_enabled: boolean;
  db_url: string;
  db_pool_size: string;
  db_meta_schema: string;
  db_data_schema: string;
}

const defaultApiHost = "127.0.0.1";
const defaultPoolSize = 4;
const defaultMetaSchema = "operor";
const defaultDataSchema = "runs";

let nextUserId = 1;

export function createUserDraft(initial?: { user?: string; token?: string; role?: SettingsRole }): WebUserDraft {
  return {
    id: nextUserId++,
    user: initial?.user ?? "",
    token: initial?.token ?? generateUserToken(),
    role: initial?.role ?? "user",
  };
}

/** Generates a 32-character URL-safe token matching `Config.isValidUserToken`. */
export function generateUserToken(): string {
  const bytes = new Uint8Array(24);
  crypto.getRandomValues(bytes);
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

export function draftFromConfig(config: SettingsConfig | null): SettingsDraft {
  const db = config?.database ?? null;
  const host = config?.api?.host ?? defaultApiHost;
  return {
    runtime_dir: config?.runtime_dir ?? "",
    state_dir: config?.state_dir ?? "",
    recipe_dir: config?.recipe_dir ?? "",
    adapter_dir: config?.adapter_dir ?? "",
    visa_lib: config?.visa_lib ?? "",
    idle_timeout: config?.operord?.idle_timeout != null ? String(config.operord.idle_timeout) : "",
    api_host: host === defaultApiHost ? "" : host,
    web_port: config?.web?.port != null ? String(config.web.port) : "",
    trusted_user_header: config?.web?.trusted_user_header ?? "",
    web_users: (config?.web?.users ?? []).map((entry) =>
      createUserDraft({ user: entry.user, token: entry.token, role: entry.role ?? "user" }),
    ),
    db_enabled: db !== null,
    db_url: db?.url ?? "",
    db_pool_size: db?.pool_size != null && db.pool_size !== defaultPoolSize ? String(db.pool_size) : "",
    db_meta_schema: db?.meta_schema && db.meta_schema !== defaultMetaSchema ? db.meta_schema : "",
    db_data_schema: db?.data_schema && db.data_schema !== defaultDataSchema ? db.data_schema : "",
  };
}

function optionalText(value: string): string | null {
  const trimmed = value.trim();
  return trimmed === "" ? null : trimmed;
}

function parseOptionalInt(label: string, raw: string, min: number, max: number): { value: number | null } | { error: string } {
  const trimmed = raw.trim();
  if (trimmed === "") return { value: null };
  if (!/^\d+$/.test(trimmed)) return { error: `${label} must be a whole number.` };
  const parsed = Number(trimmed);
  if (!Number.isSafeInteger(parsed) || parsed < min || parsed > max) {
    return { error: `${label} must be between ${min} and ${max}.` };
  }
  return { value: parsed };
}

export function configFromDraft(draft: SettingsDraft): { config: SettingsConfig } | { error: string } {
  const idleTimeout = parseOptionalInt("operord.idle_timeout", draft.idle_timeout, 0, 0xffff_ffff);
  if ("error" in idleTimeout) return idleTimeout;
  const webPort = parseOptionalInt("web.port", draft.web_port, 0, 65535);
  if ("error" in webPort) return webPort;
  const poolSize = draft.db_enabled ? parseOptionalInt("database.pool_size", draft.db_pool_size, 1, 65535) : { value: null };
  if ("error" in poolSize) return poolSize;

  return {
    config: {
      runtime_dir: optionalText(draft.runtime_dir),
      state_dir: optionalText(draft.state_dir),
      recipe_dir: optionalText(draft.recipe_dir),
      adapter_dir: optionalText(draft.adapter_dir),
      visa_lib: optionalText(draft.visa_lib),
      operord: {
        idle_timeout: idleTimeout.value,
      },
      web: {
        port: webPort.value,
        trusted_user_header: optionalText(draft.trusted_user_header),
        users: draft.web_users.map((entry) => ({
          user: entry.user.trim(),
          token: entry.token.trim(),
          role: entry.role,
        })),
      },
      api: {
        host: optionalText(draft.api_host) ?? defaultApiHost,
      },
      database: draft.db_enabled
        ? {
            url: draft.db_url.trim(),
            pool_size: poolSize.value ?? defaultPoolSize,
            meta_schema: optionalText(draft.db_meta_schema) ?? defaultMetaSchema,
            data_schema: optionalText(draft.db_data_schema) ?? defaultDataSchema,
          }
        : null,
    },
  };
}

export function draftEquals(a: SettingsDraft, b: SettingsDraft): boolean {
  if (
    a.runtime_dir !== b.runtime_dir ||
    a.state_dir !== b.state_dir ||
    a.recipe_dir !== b.recipe_dir ||
    a.adapter_dir !== b.adapter_dir ||
    a.visa_lib !== b.visa_lib ||
    a.idle_timeout !== b.idle_timeout ||
    a.api_host !== b.api_host ||
    a.web_port !== b.web_port ||
    a.trusted_user_header !== b.trusted_user_header ||
    a.db_enabled !== b.db_enabled ||
    a.db_url !== b.db_url ||
    a.db_pool_size !== b.db_pool_size ||
    a.db_meta_schema !== b.db_meta_schema ||
    a.db_data_schema !== b.db_data_schema ||
    a.web_users.length !== b.web_users.length
  ) {
    return false;
  }
  return a.web_users.every((u, i) => {
    const other = b.web_users[i]!;
    return u.user === other.user && u.token === other.token && u.role === other.role;
  });
}
