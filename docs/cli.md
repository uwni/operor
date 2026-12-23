# CLI

```text
operor [--config <path>] run -d <adapter_dir> <recipe> [--preview] [--dry-run] [--note <str>] [--visa-lib <path>]
operor [--config <path>] repl [-r <resource>] [--visa-lib <path>]
operor [--config <path>] submit -d <adapter_dir> <recipe> [--dry-run] [--note <str>] [--attach]
operor [--config <path>] ps [--json]
operor [--config <path>] attach <run> [--json]
operor [--config <path>] stop <run>
operor [--config <path>] rm <run>...
operor [--config <path>] daemon start|stop [--cancel-runs]|status|install|uninstall
operor [--config <path>] web [--port <port>] [--no-browser]
operord [--config <path>] [--visa-lib <path>] [--idle-timeout <seconds>]
```

Command behavior:

- `run` loads adapters, precompiles the recipe, and executes scheduled tasks.
- `run --preview` validates the recipe, adapters, commands, variables, and pipeline configuration without instrument I/O.
- `run --dry-run` renders commands and logs them instead of writing to the instrument, and writes no data file or SQLite database.
- Non-dry-run `operor run` executions write their run record, `run.sqlite` (unless `pipeline.database: false`), snapshots, and complete ZIP bundle under `cli-runs/<id>/` in the state directory, and copy the ZIP to `backup_dir` when configured, before the command exits.
- A run does not start when the file its recipe writes (`pipeline.file_path`) exists already. `{run}` in `file_path` gives each run a file of its own; see [the data file](recipes.md#the-data-file).
- `repl` opens a prompt for sending commands to instruments by hand, through `operord` when it is running (see [REPL](repl.md)). Use `-r` to connect on startup, or discover instruments with `list` and `open` inside the REPL.
- Press Ctrl-C during `run` to stop it gracefully: no new task or loop iteration starts, buffered frames are still written, and the summary is printed.

## Background runs with operord

`run` executes the recipe in the `operor` process itself, so the run ends with it. To keep a run going after the terminal is closed or the client crashes, hand it to `operord`, a separate program that runs recipes in the background. It is installed with `operor`, and started when a client connects: by systemd on Linux and by launchd on macOS, which the install script sets up with `operor daemon install`, and by `operor` itself on Windows:

```sh
operor submit -d test-data/adapters test-data/recipes/phase_power.yaml
operor ps                                       # list runs and their status
operor attach 20261127_032055_123_a4f9          # show a run's output, as `run` would
operor stop 20261127_032055_123_a4f9            # stop it like Ctrl-C stops `run`
operor rm 20261127_032055_123_a4f9              # delete the record of a finished run
```

- `submit` prints the run's ID; `submit --attach` shows the output right away. Run IDs are the start time in UTC and a number.
- `attach` shows the run from its first event. Ctrl-C only disconnects; the run keeps going. Its exit status follows the run's result.
- `ps --json` and `attach --json` print one JSON object per line for scripts.
- Every run's record, its output and how it ended, is kept until `operor rm` deletes it, also after `operord` exits. The record also keeps the recipe and adapters as they were compiled for the run, so later changes to them do not hide what the run did. `operor rm` removes the run's directory (including `run.sqlite`), its local ZIP bundle (`runs/<id>.zip`), and its index entry; external CSV files written to `file_path` and independent copies in `backup_dir` are never deleted.
- `operor daemon install` registers `operord` with the service manager: a socket and a service unit of your systemd user instance on Linux, a launch agent on macOS. The service manager then listens on `operord`'s socket and starts `operord` when a client connects. `operor daemon uninstall` removes them. Without systemd, run `operord` yourself, for example from your init system.
- Started that way, `operord` exits after 10 minutes without clients and runs in progress, and is started again when needed. `operor daemon start|stop|status` start it, stop it, or show whether it is running. `daemon stop` refuses while runs are in progress, unless `--cancel-runs` is given.
- `operord` never puts itself into the background. Run in a terminal, it keeps running until Ctrl-C, SIGTERM, or the terminal closes, all of which cancel the runs in progress.
- After an upgrade, a running `operord` keeps the previous version until it exits; `operor daemon status` shows both versions. The install script stops an `operord` that has no runs in progress.

`operord` keeps its files in these directories:

| | Socket and lock | Log (`operord.log`) | Run records (`runs/`, `cli-runs/`) |
|---|---|---|---|
| macOS | `~/Library/Application Support/operor` | `~/Library/Logs/operor` | `~/Library/Application Support/operor` |
| Linux | `$XDG_RUNTIME_DIR/operor`, or `/tmp/operor-<uid>` | `$XDG_STATE_HOME/operor` (`~/.local/state/operor`) | same as the log |
| Windows | `%LOCALAPPDATA%\operor` | same | same |

Set `OPEROR_RUNTIME_DIR` to move the socket and lock, and `OPEROR_STATE_DIR` to move the log and the records (`runs/` holds daemon run directories, `<id>.zip` bundles, and the rebuildable `index.sqlite` catalog; `cli-runs/` holds direct `operor run` records); both must be absolute paths. See [the design of operord](daemon.md).

## Web UI

`operor web` shows the runs of `operord` in the browser:

```sh
operor web
```

It serves a page on `127.0.0.1`, opens it in your default browser, and keeps running until Ctrl-C; the runs in `operord` keep going without it. The page lists the runs, including those started with `operor submit`, and shows a run's output, its live values and a plot of its data as it is produced. Ended runs can be downloaded as a complete ZIP bundle (metadata, logs, snapshots, SQLite and CSV when enabled), archived out of the default list, or permanently deleted from the Danger Zone with confirmation.

- Only this computer can reach the page. `operor web` prints the page's address, which ends with a token made at every start; the page works only with the token, so other users of the computer and other web pages cannot use it. Open the printed address again after restarting `operor web`.
- `--port` picks the port; by default the system picks a free one. `--no-browser` only prints the address.
- While a run is active, the plot streams live frames; for any run with a persisted CSV file or SQLite file, reloading or opening an ended run also plots downsampled historical data and offers a paginated Results table. The run's Files tab lists the CSV and SQLite paths and the compiled recipe/adapter snapshots for viewing or downloading.
- Recipes can be edited as flowcharts: open Recipes in the page, choose or create one, and save, dry-run or run it from there ([the design](daemon/web-ui-pages.md), section 8.3.5). The page lists the recipes in YAML (`.yaml`, in any case); recipes in TOML run with `operor run` but are not listed, since the editor writes YAML. Single instruments can be controlled from panels: open Instruments, choose an adapter and an address, and open the panel, which has a control for each command that only writes and a reading for each command that reads, shown as digits, a seven-segment display, a gauge, a bar, a trend or a light. While a panel is open it holds its instrument, so runs cannot use it; Release lets it go. Edited layouts are kept next to the adapter in `<adapter>.panel.json`, for all instruments of that model (section 8.3.6).
- The REPL page runs [`operor repl`](repl.md) in a terminal, with `operord` opening the instruments: the same commands, line editing and history. It keeps running, and keeps its instruments, while other pages show; `quit`, reloading or closing the page gives them back.

## Scheduling priority and sleep prevention

During non-dry-run execution, `operor` and `operord` elevate the sampler thread's scheduling priority (leaving CSV/database sinks, logging, and RPC threads at normal priority) and prevent idle system sleep where supported:

- **macOS**: The sampler thread uses `QOS_CLASS_USER_INTERACTIVE`, the launch agent installed by `operor daemon install` sets `ProcessType = Interactive`, and an IOKit `PreventUserIdleSystemSleep` assertion is held while a run is active. Closing a laptop lid, low battery, or manual sleep can still sleep the machine.
- **Windows**: The sampler thread uses `THREAD_PRIORITY_HIGHEST`, the process priority class is raised to `HIGH_PRIORITY_CLASS` and Windows 11 EcoQoS power throttling is disabled (`SetProcessInformation` / `ProcessPowerThrottling`) while runs are active, `timeBeginPeriod(1)` improves short `sleep_ms` accuracy, and `SetThreadExecutionState` prevents idle system sleep. All revert automatically when runs finish.
- **Linux**: The sampler thread requests `nice -10` via `setpriority`. Without permission for negative nice values, the run still proceeds at normal priority and logs:

  ```text
  [WARN] could not raise sampler thread priority (permission denied); sampling timing may jitter under system load
  ```

  On Linux, `operor daemon install` uses `sudo` once (skipped if the session already allows `nice -10` or runs as root) to both grant `CAP_SYS_NICE` to the binaries for immediate effect and write `/etc/security/limits.d/operor-<user>.conf` so priority elevation persists across binary upgrades after the next login; if `sudo` fails or cannot prompt in a non-interactive terminal, `daemon install` fails with an error. You can also apply either step manually:

  ```sh
  sudo setcap cap_sys_nice+ep "$(which operor)" "$(which operord)"
  ```

  or in `/etc/security/limits.d/operor-<user>.conf` (takes effect on the next login):

  ```text
  <user> soft nice -10
  <user> hard nice -10
  ```

  On Linux desktops that sleep automatically while idle, wrap long foreground runs with `systemd-inhibit` (or disable idle suspend on the lab host).

## Instruments in use

A run opens the instruments of its recipe when it starts and closes them when it ends, after its [teardown](recipes.md#teardown). While they are open, nothing else can use them:

- The runs of `operord` and the REPLs that go through it check with each other. The one that comes second fails and says who has the instrument:

  ```text
  error: cannot use instrument 'psu' at 'TCPIP0::192.168.1.20::5025::SOCKET': run 20261127_032055_123_a4f9 is using it
  ```

- Other programs, such as NI MAX, a pyvisa script, or `operor run` in another terminal, are kept out by the instrument's VISA lock, which is held while the instrument is open:

  ```text
  error: cannot open instrument 'psu' at 'TCPIP0::192.168.1.20::5025::SOCKET': another program or VISA session is using it
  ```

Where VISA cannot lock a kind of instrument, it is opened without the lock.

## Preview And Dry-Run

`--preview` stops after recipe precompilation and prints a summary of:

- Instruments and resource addresses
- Stop conditions
- Pipeline configuration
- Task intervals and step kinds

When the recipe has problems, `run` and `--preview` print them instead, one per line, with where they are:

```text
error: 'sweep.yaml' at task 2 step 3.2 var=out: invalid expression '1 / 0' at byte 0: division by zero
```

Tasks and steps are counted from 1 in these lines, in the summary and in what runs print. A step inside a `parallel` step is numbered after it: `step 3.2` is the second step inside step 3. Only `$TASK_IDX` in expressions counts tasks from 0.

`--dry-run` performs full scheduling and expression evaluation, but instrument calls are logged instead of written:

```text
[dry-run] psu.yaml -> VOLT 5,(@1,2)
```

This is useful for validating template rendering and variable flow before touching hardware.
