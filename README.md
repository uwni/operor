# Operor [ˈɔpɛrɔr]

**[Oᴘᴇʀᴏʀ](https://en.wiktionary.org/wiki/operor#Latin) Pᴇʀꜰᴏʀᴍꜱ Exᴘᴇʀɪᴍᴇɴᴛᴀʟ Rᴜɴꜱ Oɴ Rᴇꜱᴏᴜʀᴄᴇꜱ**

Operor loads instrument adapters and recipes from YAML, precompiles command templates and expressions, and executes scheduled tasks with optional preview, dry-run, CSV output, and TCP streaming.

## Requirements

- Instruments with VISA interface
- A VISA implementation to talk to instruments at runtime, such as NI-VISA or Keysight IO Libraries[^1]
- On Windows, Windows 10 version 1803 or later

[^1]: `--preview` does not open VISA sessions, so it can be used without a VISA library installed.


## Installation
- For **Linux** or **macOS** users, Run
  ```sh
  # download and install operor via a install script
  curl -fsSL https://raw.githubusercontent.com/uwni/operor/main/install.sh | sh
  # or use wget instead via
  wget -qO- https://raw.githubusercontent.com/uwni/operor/main/install.sh | sh
  ```

> [!NOTE]
> **macOS** users may get a Gatekeeper warning because the binary is not signed/notarized. If that happens, allow it manually in **System Settings -> Privacy & Security**.
  
- For **Microsoft Windows** users, Run

 ```ps
 powershell -ExecutionPolicy Bypass -NoProfile -Command "iwr https://raw.githubusercontent.com/uwni/operor/main/install.ps1 | iex"
 ```

## Requirements

To run an existing Operor binary, only the VISA runtime is required. You can download it from [National Instrument](https://www.ni.com/en/support/downloads/drivers/download.ni-visa.html).

If your VISA library is not installed in a standard location, pass it explicitly with `--visa-lib <path>`.

## Quick Start

Preview the bundled example recipe without opening instruments:

```sh
operor run -d test-data/adapters test-data/recipes/r1_set.yaml --preview
```

Open an interactive REPL and discover instruments:

```sh
operor repl
```

Or connect directly to a known resource:

```sh
operor repl -r USB0::...::INSTR
```

Execute a recipe:

```sh
operor run -d test-data/adapters test-data/recipes/r1_set_voltage.yaml
```

## CLI

```text
operor run -d <adapter_dir> <recipe> [--preview] [--dry-run] [--visa-lib <path>]
operor repl [-r <resource>] [--visa-lib <path>]
operor submit -d <adapter_dir> <recipe> [--dry-run] [--attach]
operor ps [--json]
operor attach <run> [--json]
operor stop <run>
operor rm <run>...
operor daemon start|stop [--cancel-runs]|status|install|uninstall
operor web [--port <port>] [--no-browser]
operord [--visa-lib <path>] [--idle-timeout <seconds>]
```

Command behavior:

- `run` loads adapters, precompiles the recipe, and executes scheduled tasks.
- `run --preview` validates the recipe, adapters, commands, variables, and pipeline configuration without instrument I/O.
- `run --dry-run` renders commands and logs them instead of writing to the instrument.
- `repl` opens a prompt for sending commands to instruments by hand, through `operord` when it is running (see [REPL](#repl)). Use `-r` to connect on startup, or discover instruments with `list` and `open` inside the REPL.
- Press Ctrl-C during `run` to stop it gracefully: no new task or loop iteration starts, buffered frames are still written, and the summary is printed.

### Background runs with operord

`run` executes the recipe in the `operor` process itself, so the run ends with it. To keep a run going after the terminal is closed or the client crashes, hand it to `operord`, a separate program that runs recipes in the background. It is installed with `operor`, and started when a client connects: by systemd on Linux and by launchd on macOS, which the install script sets up with `operor daemon install`, and by `operor` itself on Windows:

```sh
operor submit -d test-data/adapters test-data/recipes/r1_set_voltage.yaml
operor ps                                  # list runs and their status
operor attach 20261118-153012-1            # show a run's output, as `run` would
operor stop 20261118-153012-1              # stop it like Ctrl-C stops `run`
operor rm 20261118-153012-1                # delete the record of a finished run
```

- `submit` prints the run's ID; `submit --attach` shows the output right away. Run IDs are the start time in UTC and a number.
- `attach` shows the run from its first event. Ctrl-C only disconnects; the run keeps going. Its exit status follows the run's result.
- `ps --json` and `attach --json` print one JSON object per line for scripts.
- Every run's record, its output and how it ended, is kept until `operor rm` deletes it, also after `operord` exits. The data a recipe writes to its `file_path` is not part of the record and is never deleted.
- `operor daemon install` registers `operord` with the service manager: a socket and a service unit of your systemd user instance on Linux, a launch agent on macOS. The service manager then listens on `operord`'s socket and starts `operord` when a client connects. `operor daemon uninstall` removes them. Without systemd, run `operord` yourself, for example from your init system.
- Started that way, `operord` exits after 10 minutes without clients and runs in progress, and is started again when needed. `operor daemon start|stop|status` start it, stop it, or show whether it is running. `daemon stop` refuses while runs are in progress, unless `--cancel-runs` is given.
- `operord` never puts itself into the background. Run in a terminal, it keeps running until Ctrl-C, SIGTERM, or the terminal closes, all of which cancel the runs in progress.
- After an upgrade, a running `operord` keeps the previous version until it exits; `operor daemon status` shows both versions. The install script stops an `operord` that has no runs in progress.

`operord` keeps its files in these directories:

| | Socket and lock | Log (`operord.log`) | Run records (`runs/`) |
|---|---|---|---|
| macOS | `~/Library/Application Support/operor` | `~/Library/Logs/operor` | `~/Library/Application Support/operor` |
| Linux | `$XDG_RUNTIME_DIR/operor`, or `/tmp/operor-<uid>` | `$XDG_STATE_HOME/operor` (`~/.local/state/operor`) | same as the log |
| Windows | `%LOCALAPPDATA%\operor` | same | same |

Set `OPEROR_RUNTIME_DIR` to move the socket and lock, and `OPEROR_STATE_DIR` to move the log and the records; both must be absolute paths. See [docs/daemon.md](docs/daemon.md) for the design.

### Web UI

`operor web` shows the runs of `operord` in the browser:

```sh
operor web
```

It serves a page on `127.0.0.1`, opens it in your default browser, and keeps running until Ctrl-C; the runs in `operord` keep going without it. The page lists the runs, including those started with `operor submit`, and shows a run's output, its live values and a plot of its data as it is produced. Runs can be stopped and removed there.

- Only this computer can reach the page. `operor web` prints the page's address, which ends with a token made at every start; the page works only with the token, so other users of the computer and other web pages cannot use it. Open the printed address again after restarting `operor web`.
- `--port` picks the port; by default the system picks a free one. `--no-browser` only prints the address.
- The plot shows the frames produced while the page is open. All data are in the file the recipe writes (`pipeline.file_path`).
- Editing recipes as flowcharts and controlling single instruments are planned; see section 8.3 of [docs/daemon.md](docs/daemon.md).

> [!WARNING]
> Prevent your device from sleeping during experiments while running a recipe. Unexpected sleep can interrupt a running workflow; for example, on macOS you can use `caffeinate` to keep the system awake.

### Instruments in use

A run opens the instruments of its recipe when it starts and closes them when it ends, after its [teardown](#teardown). While they are open, nothing else can use them:

- The runs of `operord` and the REPLs that go through it check with each other. The one that comes second fails and says who has the instrument:

  ```text
  error: cannot use instrument 'psu' at 'TCPIP0::192.168.1.20::5025::SOCKET': run 20261119-092230-1 is using it
  ```

- Other programs, such as NI MAX, a pyvisa script, or `operor run` in another terminal, are kept out by the instrument's VISA lock, which is held while the instrument is open:

  ```text
  error: cannot open instrument 'psu' at 'TCPIP0::192.168.1.20::5025::SOCKET': another program or VISA session is using it
  ```

Where VISA cannot lock a kind of instrument, it is opened without the lock.


## Core Concepts

Operor has two configuration layers:

- Adapters define instrument metadata and command templates in YAML.
- Recipes define instruments, variables, task schedules, expressions, and sinks in YAML.

### Adapter Files

Adapter documents are YAML files with optional metadata, an optional `instrument` section for VISA session defaults, and a `commands` object.

```yaml
metadata:
  version: "1.2.3"
  description: Bench power supply
instrument:
  timeout_ms: 2500
  write_termination: "\n"
  read_termination: "\n"
  query_delay_ms: 25
  chunk_size: 4096
  manufacturer: Keysight Technologies
  models:
    - E36312A
  firmware: "1.10"
  bool_format:
    "true": "ON"
    "false": "OFF"
  float_precision: 3
commands:
  set_voltage:
    write: "VOLT {voltage:float},(@{channels:list})"
    args:
      channels:
        separator: ","
  set_trigger_source:
    write: "TRIG:SOUR {source:option}"
    args:
      source:
        options:
          IMM: IMM
          BUS: BUS
          EXT: EXT
  measure_voltage:
    write: "MEAS:VOLT?"
    read: float
  measure_all:
    write: "MEAS:ALL?"
    read: [float, float]
  measure_channels:
    write: "MEAS:VOLT?[ (@{channels:list})]"
    args:
      channels:
        separator: ","
    read:
      split: ","
      type: float
```

Notes:

- Command template placeholders use `{name:type}` syntax, where `type` is one of `int`, `float`, `bool`, `string`, `option`, or `list`.
- Placeholder names must be valid identifiers.
- `{name:list}` renders a list argument joined by the `separator` specified in `args`.
- Wrapping a template segment in `[...]` makes it optional — emitted only when the argument is provided.
- Command `args` can define formatting rules. `precision` on an argument overrides `float_precision` for that placeholder.
- `options` defines a key-to-SCPI-value mapping. The key is used in the recipe; the value is sent to the instrument. Both are strings.
- Use `{name:bool}` with `bool_format` to send instrument-specific true/false text (e.g. `"ON"`/`"OFF"`). `bool_format` can be set adapter-wide in `instrument` or per-argument in `args`.
- A command with `read: float | int | string | bool` reads and parses a scalar response after the write.
- Use `read: [float, float]` for a fixed-length comma-separated response; the parsed result is stored as a list.
- Use `read: {split: ",", type: float}` for a variable-length response split by separator — the result length matches the number of tokens returned by the instrument.
- For a fixed-length response with a non-comma separator or heterogeneous types, use `read: {split: ";", items: [int, string]}`.
- `float_precision` sets the default number of decimal places for all `float` arguments in this adapter.
- `write_termination` is appended automatically to every command sent through that adapter.
- `read_termination`, `timeout_ms`, `query_delay_ms`, and `chunk_size` tune the VISA session used for instruments that reference the adapter.

### Recipe Files

Recipe documents are YAML files with these top-level sections:

- `instruments`: named instrument instances with an adapter file and VISA resource string
- `consts`: optional compile-time constant values used by expressions
- `vars`: initial variable values used by expressions and `assign` slots
- `tasks`: ordered list of task definitions
- `teardown`: optional steps that run after the tasks however they ended, see [Teardown](#teardown)
- `pipeline`: optional CSV and TCP sink configuration
- `stop_when`: optional stop condition expression

Example:

```yaml
instruments:
  psu:
    adapter: psu.yaml
    resource: "USB0::1::INSTR"
consts:
  target_voltage: 5
vars:
  measured_voltage: 0
  delta: 0
pipeline:
  mode: realtime
  record: [measured_voltage, delta]
  file_path: samples.csv
tasks:
  - name: Measure Loop
    while: true
    steps:
      - call: psu.set_voltage
        args:
          voltage: "${target_voltage}"
          channels: [1, 2]
      - call: psu.measure_voltage
        assign: measured_voltage
      - compute: "${measured_voltage} - ${target_voltage}"
        assign: delta
        if: "$ITER > 0"
stop_when: "$ELAPSED_MS >= 2000 || $ITER >= 20"
```

Recipe notes:

- Each task requires a `name` field used for logging.
- Tasks can be sequential (just `steps`), conditional (`if` guard), or looping (`while` condition).
- `if` is optional on both `call` and `compute` steps — the step is skipped when the expression is falsy.
- Use `sleep_ms: 100` as a step to pause between iterations.
- Step arguments can be scalars or lists.
- A string argument written exactly as `${name}` is treated as a runtime variable reference.
- `assign` stores a response or compute result into a declared variable slot.
- Variables referenced by `${name}` or `assign` must be declared in `vars`.
- `consts` are resolved at compile time; they cannot be reassigned at runtime.
- `float_precision` at the recipe top level sets a global default for float rendering that applies to all adapters used by this recipe.

### Teardown

`teardown` lists steps that run after the tasks, whether they finished, failed, or were stopped with Ctrl-C or `operor stop`. Use it to leave the instruments in a safe state:

```yaml
teardown:
  - call: psu.set_voltage
    args:
      voltage: 0
      channels: [1, 2]
```

- The steps are written like a task's steps and can use the recipe's variables.
- When a step fails, the error is reported and the remaining steps still run. The run then fails, also when it was stopped, unless it had already failed for another reason.
- All teardown steps together may take 20 seconds; steps that have not started by then are skipped.
- A run whose instruments could not be opened has not started, so it has no teardown.

## Iterations

An **iteration** is one complete execution of a task's step list. Every time a task finishes running all of its steps from top to bottom, that counts as one iteration. The global iteration counter `$ITER` starts at 0 and increments by 1 after each iteration.

Iterations drive two key behaviors:

1. **Pipeline output** — at the end of each iteration, all `assign` values recorded during that run are collected into a single frame and pushed to the pipeline (CSV file, TCP stream). One iteration = one row in the output.
2. **Stop conditions** — `stop_when` is evaluated between iterations. `$ITER` reflects the number of completed iterations so far.

For a **sequential** task (no `while` or `if`), the steps run exactly once — that is one iteration. For a **loop** task (`while: true`), each pass through the step list is one iteration. For a **conditional** task (`if: ...`), the steps run at most once, producing zero or one iteration depending on the guard.

### Non-iterating tasks

Set `iter: false` on a task to mark it as setup work that should not count as an iteration:

```yaml
tasks:
  - name: Configure
    iter: false
    steps:
      - call: psu.set_range
        args:
          range: 10
  - name: Measure Loop
    while: "$ITER < 100"
    steps:
      - call: psu.measure_voltage
        assign: measured
```

A task with `iter: false` does not increment `$ITER` and does not emit a pipeline frame. `$ITER` is still `0` when the first iterating task starts. This is useful for one-time initialization steps (configuring a sensor, enabling outputs, waiting for settling) that precede the main measurement loop.

Set `expected_iterations` at the recipe top level to tell the runtime how many iterations to expect. This enables progress reporting (e.g. progress bars).

```yaml
expected_iterations: 100
```

## Expressions

Expressions are used by `compute` and `if`.

Supported syntax:

### Variables

| Item | Meaning | Use | Example |
| --- | --- | --- | --- |
| `${name}` | Variable reference. Reads a value from `vars`. | Use recipe variables in `if` and `compute`. | `${target_voltage}` |
| `$ITER` | Global iteration counter, starting at `0`. | Stop conditions, warm-up logic, periodic logic. | `$ITER >= 20` |
| `$TASK_IDX` | Zero-based task index in the `tasks` list. | Task-specific branching in shared expressions. | `$TASK_IDX == 1` |
| `$ELAPSED_MS` | Elapsed runtime in milliseconds since execution start. | Time-based stop/guard conditions. | `$ELAPSED_MS >= 2000` |

### Operators

| Item | Meaning | Use | Example |
| --- | --- | --- | --- |
| `+` | Addition. | Numeric sum. | `${a} + ${b}` |
| `-` | Subtraction. | Numeric difference. | `${measured} - ${target}` |
| `*` | Multiplication. | Numeric product/scaling. | `${voltage} * 0.1` |
| `/` | Division. | Numeric ratio/average. | `${sum} / 2` |
| `>` | Greater-than comparison. | True when left side is greater than right side. | `${temp} > 40` |
| `<` | Less-than comparison. | True when left side is less than right side. | `${delta} < 0.1` |
| `>=` | Greater-than-or-equal comparison. | Inclusive upper/lower bound checks. | `$ITER >= 10` |
| `<=` | Less-than-or-equal comparison. | Inclusive threshold checks. | `$ELAPSED_MS <= 5000` |
| `==` | Equality comparison. | Exact numeric equality checks. | `$TASK_IDX == 0` |
| `!=` | Inequality comparison. | Not-equal checks. | `${state} != 0` |
| `&&` | Logical AND. | True only if both sides are true. | `$ITER > 0 && ${delta} < 0.1` |
| `\|\|` | Logical OR. | True if either side is true. | `$ELAPSED_MS > 2000 || $ITER > 100` |
| `!` | Logical NOT. | Invert a condition. | `!(${ok} == 1)` |
| `( ... )` | Parentheses/grouping. | Control evaluation order. | `(${a} + ${b}) / 2` |

### Functions

| Item | Meaning | Use | Example |
| --- | --- | --- | --- |
| `min(x, y)` | Smaller of two values. | Clamp to an upper limit. | `min(${v}, 10)` |
| `max(x, y)` | Larger of two values. | Clamp to a lower limit. | `max(${v}, 0)` |

All expression math is evaluated as `f64`. A non-zero result is treated as true.

Important distinction:

- Adapter command templates use `{name:type}` placeholders.
- Recipe expressions use `${name}` variable references.

## Preview And Dry-Run

`--preview` stops after recipe precompilation and prints a summary of:

- Instruments and resource addresses
- Stop conditions
- Pipeline configuration
- Task intervals and step kinds

`--dry-run` performs full scheduling and expression evaluation, but instrument calls are logged instead of written:

```text
[dry-run] psu.yaml -> VOLT 5,(@1,2)
```

This is useful for validating template rendering and variable flow before touching hardware.

## Sampling Pipeline

Execution uses a dedicated sampler thread plus an SPSC ring buffer so slow sinks do not block instrument sampling.

- The sampler thread performs instrument I/O and produces task-level result frames.
- A worker thread drains the ring buffer and performs slower output work.
- High buffer usage emits warnings.
- Buffer overflow stops scheduling new work and is reported in the final summary.

Pipeline fields:

```yaml
pipeline:
  mode: realtime
  buffer_size: 8192
  warn_usage_percent: 90
  file_path: samples.csv
  network_host: 127.0.0.1
  network_port: 9000
  record: all
```

Notes:

- `mode` currently selects default behavior such as conservative versus throughput-oriented buffer sizing.
- `buffer_size` is normalized internally to a power of two.
- `warn_usage_percent` must be between 1 and 100.
- `file_path` writes CSV rows using recorded `assign` values.
- `network_host` and `network_port` stream the same task-level frames as JSON over TCP.
- `record` can be `all` or an explicit list of `assign` variable names.
- Relative sink paths are resolved from the recipe file directory.

## REPL

`operor repl` sends commands to instruments by hand. Open instruments with `open`, each under a name, and select one to talk to it without naming it:

```text
list                List the VISA instruments; open ones show their name.
open [<resource>]   Open an instrument, or pick one from a list.
                    'open <resource> as <name>' names it; otherwise it is d1, d2, ...
select [<name>]     Select an instrument, or deselect.
write <command>     Send a command to the selected instrument.
read                Read a response from it.
query <command>     Send a command and read the response.
set <key> <value>   Change a setting of the selected instrument.
close [<name>]      Close an instrument (default: the selected one).
help                Show the commands that apply right now.
quit                Leave the REPL.
```

`<name>.write`, `<name>.read`, `<name>.query` and `<name>.set` do the same for the instrument with that name. The first instrument you open is selected. `set` changes `timeout_ms`, `read_termination`, `write_termination`, `query_delay_ms` and `chunk_size`; terminations have at most 4 bytes, written with `\n`, `\r`, `\t` and `\\` for control characters:

```text
repl> open TCPIP0::192.168.1.20::5025::SOCKET as psu
Connected to TCPIP0::192.168.1.20::5025::SOCKET (psu)
repl[psu]> set read_termination \n
ok
repl[psu]> set write_termination \n
ok
repl[psu]> query *IDN?
Keysight Technologies,E36312A,MY12345678,1.10
```

When `operord` is running, or the service manager starts it on demand, the REPL has `operord` open the instruments, and says so when it starts. Then a run and the REPL never use an instrument at the same time (see [Instruments in use](#instruments-in-use)), and the instruments are given back when the REPL ends, also when it is killed. `--visa-lib` is ignored then, since `operord` loads VISA itself. Without `operord`, the REPL opens the instruments itself.

Examples:

```sh
# Start disconnected, discover and connect interactively
operor repl

# Connect to a known resource on startup
operor repl -r USB0::0x0957::0x1798::MY12345678::INSTR
```

## Examples

Bundled examples live in:

- `test-data/adapters/`
- `test-data/recipes/`

Useful starting points:

- `test-data/adapters/psu.yaml`
- `test-data/adapters/dmm.yaml`
- `test-data/recipes/r1_set.yaml`
- `test-data/recipes/r1_set_voltage.yaml`
- `test-data/recipes/r2_stop_when.yaml`
