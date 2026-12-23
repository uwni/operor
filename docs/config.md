# Settings

`operor` and `operord` read their settings from a TOML file when they start. Every setting is optional; without the file, or without a setting, the defaults apply. Command-line options take precedence over the file, and `OPEROR_RUNTIME_DIR` / `OPEROR_STATE_DIR` override `runtime_dir` / `state_dir`.

| Platform | Settings file |
|---|---|
| macOS | `~/Library/Application Support/operor/config.toml` |
| Linux | `$XDG_CONFIG_HOME/operor/config.toml` (`~/.config/operor/config.toml`) |
| Windows | `%LOCALAPPDATA%\operor\config.toml` |

`--config <file>` reads another file instead, for example in scripts and tests; it goes before the command, as in `operor --config ./test.toml submit …`, and `operord --config <file>` takes it too. A file given this way must exist. `operor daemon install` passes it on to the `operord` that the service manager starts, and `operor` passes it to the `operord` it starts on Windows, so both read the same settings. `operor daemon status` shows the settings file `operord` read.

```toml
# Directories. Relative paths are resolved relative to this file's directory.
runtime_dir = "/tmp/operor"          # operord's socket and lock
state_dir = "/data/operor"           # operord's log; run records go into runs/ (and cli-runs/)
# backup_dir = "/Volumes/Lab/Operor" # optional mounted directory for automatic ZIP backups
recipe_dir = "/home/lab/recipes"     # where the web UI's Recipes page starts
adapter_dir = "/home/lab/adapters"   # default adapters for run, submit, and web UI
visa_lib = '/opt/visa/libvisa.so'    # path or library name resolved by the OS

[storage]
buffer_mib = 128                     # per-run frame buffer memory limit (MiB)
global_buffer_mib = 512              # process-wide frame buffer memory limit (MiB)
overflow = "drop_newest"             # drop_newest | drop_oldest | abort
disk_full = "retry"                  # retry | disable | abort
batch_size = 1000                    # SQLite commit threshold (frames)
interval_ms = 1000                   # SQLite commit threshold (milliseconds)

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

```

Windows paths are easiest in single quotes, which TOML takes literally: `visa_lib = 'C:\Windows\System32\visa64.dll'`.

## Settings Reference

| Setting | Read by | Default | Override |
|---|---|---|---|
| `runtime_dir` | `operor`, `operord` | platform runtime dir | `OPEROR_RUNTIME_DIR` |
| `state_dir` | `operord`, `operor` | platform state dir | `OPEROR_STATE_DIR` |
| `backup_dir` | `operor run`, `operord` | none (backups disabled) | — |
| `recipe_dir` | `operor web` | working directory | — |
| `adapter_dir` | `operor run`, `submit`, `web` | none (`-d` required) | `-d`, `--adapter-dir` |
| `visa_lib` | `operor run`, `repl`, `operord` | platform VISA library | `--visa-lib` |
| `storage.buffer_mib` | `operor run`, `operord` | `128` | `pipeline.buffer_mib` |
| `storage.global_buffer_mib` | `operor run`, `operord` | `512` | — |
| `storage.overflow` | `operor run`, `operord` | `drop_newest` | `pipeline.overflow` |
| `storage.disk_full` | `operor run`, `operord` | `retry` | `pipeline.disk_full` |
| `storage.batch_size` | `operor run`, `operord` | `1000` | `pipeline.batch_size` |
| `storage.interval_ms` | `operor run`, `operord` | `1000` | `pipeline.interval_ms` |
| `operord.idle_timeout` | `operord` | `600` under service manager, else `0` | `operord --idle-timeout` |
| `web.port` | `operor web` | random free port | `operor web --port` |
| `web.trusted_user_header` | `operor web` | none | — |
| `web.users` | `operor web` | empty (random token) | — |
| `api.host` | `operor run`, `operord` | `127.0.0.1` | — |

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

## SQLite storage

Operor loads the system SQLite library. Use the operating system library on
macOS or Windows and install libsqlite3 on Linux. Remove the old `[database]`
section. See [per-run storage](recipes.md#database-storage) for recipe settings.

```toml
# Optional top-level path. Use an existing mounted directory.
backup_dir = "/Volumes/Lab/Operor"

[storage]
buffer_mib = 128
global_buffer_mib = 512
overflow = "drop_newest"
disk_full = "retry"
batch_size = 1000
interval_ms = 1000
```

The values above show the storage defaults. Omit `backup_dir` to disable
automatic copying. Recipe `pipeline` values override the storage settings
except for the process-wide `global_buffer_mib`. The limits cover queued
frames and retained batches, not total process memory. SQLite commits when
either the batch size or the time since the first buffered frame reaches
its limit. The final flush commits a partial batch.

- `overflow` accepts `drop_newest`, `drop_oldest` or `abort`. If the consumer
  is taking the oldest frame, the sampler can drop the incoming frame to avoid waiting.
- `disk_full` accepts `retry` within the buffer budget, `disable` for the
  affected sink, or `abort` to stop the run. A failed final flush can leave
  incomplete data.

The daemon queues ZIP creation after each run and backs up the same ZIP
when idle. A backup gets three attempts, with manual retry in Runs.
Archiving verifies the ZIP before removing the expanded directory.
Unarchive to query measurements again. Removing a run leaves independent
backups and external CSV files intact. Direct CLI runs use `cli-runs/`
and finish packaging and backup before the command returns. Separate
processes do not share a scheduler or memory budget.
