# Settings

`operor` and `operord` read their settings from a TOML file when they start. Every setting is optional; without the file, or without a setting, the defaults apply. Command-line options take precedence over the file, and `OPEROR_RUNTIME_DIR` / `OPEROR_STATE_DIR` override `runtime_dir` / `state_dir`.

| Platform | Settings file |
|---|---|
| macOS | `~/Library/Application Support/operor/config.toml` |
| Linux | `$XDG_CONFIG_HOME/operor/config.toml` (`~/.config/operor/config.toml`) |
| Windows | `%LOCALAPPDATA%\operor\config.toml` |

`--config <file>` reads another file instead, for example in scripts and tests; it goes before the command, as in `operor --config ./test.toml submit …`, and `operord --config <file>` takes it too. A file given this way must exist. `operor daemon install` passes it on to the `operord` that the service manager starts, and `operor` passes it to the `operord` it starts on Windows, so both read the same settings. `operor daemon status` shows the settings file `operord` read and the configured database target (if any).

```toml
# Directories. Relative paths are resolved relative to this file's directory.
runtime_dir = "/tmp/operor"          # operord's socket and lock
state_dir = "/data/operor"           # operord's log; run records go into runs/
recipe_dir = "/home/lab/recipes"     # where the web UI's Recipes page starts
adapter_dir = "/home/lab/adapters"   # default adapters for run, submit, and web UI
visa_lib = '/opt/visa/libvisa.so'    # path or library name resolved by the OS

[operord]
idle_timeout = 600                   # seconds without clients and runs; 0 = never exit

[web]
port = 7070                          # port of operor web
# trusted_user_header = "X-Auth-User" # optional header set by a reverse proxy

# Optional static multi-user tokens (omit for the default random single-user token)
# [[web.users]]
# user = "alice"
# token = "alice-long-random-token-1234"
# role = "admin"
#
# [[web.users]]
# user = "bob"
# token = "bob-long-random-token-567890"
# role = "user"

[api]
host = "127.0.0.1"                   # bind address for pipeline.api_port frame servers

[database]
url = "postgresql://operor:secret@db.lab:5432/measurements"
pool_size = 4
meta_schema = "operor"               # metadata & content-addressed recipe/adapter snapshots
data_schema = "runs"                 # default schema for per-run measurement tables
```

Windows paths are easiest in single quotes, which TOML takes literally: `visa_lib = 'C:\Windows\System32\visa64.dll'`.

## Settings Reference

| Setting | Read by | Default | Override |
|---|---|---|---|
| `runtime_dir` | `operor`, `operord` | platform runtime dir | `OPEROR_RUNTIME_DIR` |
| `state_dir` | `operord`, `operor` | platform state dir | `OPEROR_STATE_DIR` |
| `recipe_dir` | `operor web` | working directory | — |
| `adapter_dir` | `operor run`, `submit`, `web` | none (`-d` required) | `-d`, `--adapter-dir` |
| `visa_lib` | `operor run`, `repl`, `operord` | platform VISA library | `--visa-lib` |
| `operord.idle_timeout` | `operord` | `600` under service manager, else `0` | `operord --idle-timeout` |
| `web.port` | `operor web` | random free port | `operor web --port` |
| `web.trusted_user_header` | `operor web` | none | — |
| `web.users` | `operor web` | empty (random token) | — |
| `api.host` | `operor run`, `operord` | `127.0.0.1` | — |
| `database.url` | `operor run`, `operord` | none | — |
| `database.pool_size` | `operor run`, `operord` | `4` | — |
| `database.meta_schema` | `operor run`, `operord` | `"operor"` | — |
| `database.data_schema` | `operor run`, `operord` | `"runs"` | `pipeline.database.schema` |

- `runtime_dir` holds `operord.sock`. Socket paths have an OS limit (103 bytes on macOS, 107 on Linux), so scripts and tests should pick a short directory.
- Settings are read at startup. After changing `config.toml`, run `operor daemon stop` so the next client starts `operord` with the new file. After changing `runtime_dir` or `--config`, re-run `operor daemon install`.
- Unknown settings or wrong types are reported immediately with the full key name (for example `unknown setting 'web.prot'`).
- `api.host` controls the bind address of each recipe's `pipeline.api_port` frame server (see [the frame server](api.md)).

## Multi-User Web Access

When neither `web.users` nor `web.trusted_user_header` is set, `operor web` keeps its zero-config default: a single random 32-byte hex token printed at startup.

For shared lab machines or reverse-proxy setups:

- **`[[web.users]]`** assigns each user a unique token (at least 16 URL-safe characters from `[A-Za-z0-9._~-]`), a username (`user`), and a `role` (`"user"` or `"admin"`, default `"user"`). Each user opens `http://127.0.0.1:<port>/#token=<their-token>`.
- **`web.trusted_user_header`** names an HTTP header (such as `X-Auth-User` or `Remote-User`) populated by an authenticating reverse proxy (Authelia, OAuth2 Proxy, Tailscale Serve, etc.). Only set this when `operor web` is reachable exclusively through that trusted proxy.

The gateway enforces identity on every `/rpc` and `/repl` WebSocket connection: it replaces any browser-supplied identity in `hello` with the authenticated user and role. Regular users can view runs and stop/remove their own runs; admins can manage any run.

## PostgreSQL Storage

Recipes with `pipeline.database` store metadata and frames in the PostgreSQL server configured under `[database]` (see [Recipe files](recipes.md#database-storage)).

- `url` uses standard PostgreSQL URI syntax: `postgresql://user:password@host:port/database` (percent-encode special characters like `@` or `:` in passwords). Supported query parameters are `tcp_user_timeout` (milliseconds) and `sslmode=disable`. TLS (`sslmode=require` / `verify-full`) is not supported because the PostgreSQL driver is built without OpenSSL; use it on a trusted network or through an SSH/WireGuard tunnel.
- Protect `config.toml` with restrictive permissions (`chmod 600` on Unix) because it contains the database password.
- `meta_schema` (default `operor`) stores content-addressed snapshots, run metadata, and asynchronously archived run events (`recipes`, `adapters`, `runs`, `run_adapters`, `run_events`). `data_schema` (default `runs`) holds one unquoted timestamped measurement table per run. Both schema names must be valid PostgreSQL identifiers (at most 63 bytes).
- `operord` initializes its pool lazily and probes reachability in the background on startup. An unreachable database does not prevent `operord` from starting; only runs with `pipeline.database` enabled fail until the database is reachable.
- PostgreSQL support is optional at build time: building with `zig build -Dpg=false` omits the `pg` driver completely. Any run that configures `[database]` in a `-Dpg=false` build reports that PostgreSQL support was disabled at build time.
