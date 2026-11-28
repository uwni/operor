# Recipe Files

Recipe documents are YAML files with these top-level sections:

- `instruments`: named instrument instances with an adapter file and VISA resource string
- `consts`: optional compile-time constant values used by expressions
- `vars`: initial variable values used by expressions and `assign` slots
- `tasks`: ordered list of task definitions
- `teardown`: optional steps that run after the tasks however they ended, see [Teardown](#teardown)
- `pipeline`: the data file (`file_path`), optional PostgreSQL storage (`database`), the frame server (`api_port`) and buffering
- `stop_when`: optional stop condition expression

Example:

```yaml
instruments:
  psu:
    adapter: psu.yaml
    resource: "USB0::1::INSTR"
  thermostat:
    adapter: tc.yaml
    resource: "ASRL1::INSTR"
    serial:
      baud_rate: 115200
      parity: none
consts:
  target_voltage: 5
vars:
  measured_voltage: 0
  delta: 0
pipeline:
  record: [measured_voltage, delta]
  file_path: "data/{recipe}-{run}.csv"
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

- Each instrument entry requires `adapter` and `resource`, and may include an optional `serial` block (`baud_rate`, `data_bits`, `parity`, `stop_bits`, `flow_control`) that overrides the adapter's `instrument.serial` defaults for that instrument. Unlike adapter defaults, a recipe-level `serial` block fails if the resource is not a serial (`ASRL`) instrument.
- Each task requires a `name` field used for logging.
- Tasks can be sequential (just `steps`), conditional (`if` guard), looping (`while` condition), or run once for every combination of variables' values (`cross_join`, see [Cartesian products](#cartesian-products)).
- `if` is optional on both `call` and `compute` steps — the step is skipped when the expression is falsy.
- Use `sleep_ms: 100` as a step to pause between iterations.
- Step arguments can be scalars or lists.
- A string argument written exactly as `${name}` is treated as a runtime variable reference.
- `assign` stores a response or compute result into a declared variable slot.
- Variables referenced by `${name}` or `assign` must be declared in `vars`.
- `consts` are resolved at compile time; they cannot be reassigned at runtime.
- `float_precision` at the recipe top level sets a global default for float rendering that applies to all adapters used by this recipe.

## Teardown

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

1. **Pipeline output** — at the end of each iteration, all `assign` values recorded during that run are collected into a single frame and pushed to the pipeline (the data file, the `api_port` server). One iteration = one row in the output.
2. **Stop conditions** — `stop_when` is evaluated between iterations. `$ITER` reflects the number of completed iterations so far.

For a **sequential** task (no `while` or `if`), the steps run exactly once — that is one iteration. For a **loop** task (`while: true`), each pass through the step list is one iteration. For a **conditional** task (`if: ...`), the steps run at most once, producing zero or one iteration depending on the guard. For a **cross join** (`cross_join`), each combination that its guard does not skip is one iteration.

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

## Cartesian products

A task with `cross_join` runs its steps once for every combination of values of some variables, as nested loops would:

```yaml
vars:
  voltage: 0.0
  channel: 1
tasks:
  - name: Sweep
    cross_join:
      voltage: [1.0, 1.5, 2.0]
      channel: [1, 2]
    steps:
      - call: psu.set_voltage
        args:
          voltage: "${voltage}"
          channels: ["${channel}"]
      - call: dmm.measure
        assign: reading
```

The steps run six times: with voltage 1.0 and channel 1, voltage 1.0 and channel 2, voltage 1.5 and channel 1, and so on. The first variable is the outermost loop, and the last one changes fastest.

- The variables must be declared in `vars`, and their values must be constants of the type of their value there; an integer is taken as a float for a float variable. A variable that holds a list cannot be part of a cross join.
- Each combination is one iteration: it counts in `$ITER` and writes a frame, unless the task has `iter: false`. `record: all` records the variables, so each row of the output has its combination.
- `if` is checked before each combination; a combination for which it is false is skipped.
- `stop_when` is checked between combinations.
- A task with `cross_join` cannot also have `while`.
- After the task, the variables keep the values of the last combination.
- `operor run --preview` shows how many combinations a task has. `test-data/recipes/cross_join_sweep.yaml` is an example that runs on the fake instrument (CONTRIBUTE.md).

## Expressions

Expressions are used by `compute`, `if`, `while` and `stop_when`.

Supported syntax:

### Variables

| Item | Meaning | Use | Example |
| --- | --- | --- | --- |
| `${name}` | Variable reference. Reads a value from `vars`. | Use recipe variables in `if` and `compute`. | `${target_voltage}` |
| `$ITER` | Global iteration counter, starting at `0`. | Stop conditions, warm-up logic, periodic logic. | `$ITER >= 20` |
| `$TASK_IDX` | Zero-based task index in the `tasks` list. What operor prints counts tasks from 1: `$TASK_IDX == 1` is task 2. | Task-specific branching in shared expressions. | `$TASK_IDX == 1` |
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

Integers stay integers; a float on either side gives a float, and `/` always does. Comparisons give booleans. A condition is false when it is `false`, zero or an empty string.

Important distinction:

- Adapter command templates use `{name:type}` placeholders.
- Recipe expressions use `${name}` variable references.

## Sampling Pipeline

Execution uses a dedicated sampler thread plus an SPSC ring buffer so slow sinks do not block instrument sampling.

- The sampler thread performs instrument I/O and produces task-level result frames.
- A worker thread drains the ring buffer and performs slower output work.
- High buffer usage emits warnings.
- Buffer overflow stops scheduling new work and is reported in the final summary.

Pipeline fields:

```yaml
pipeline:
  buffer_size: 8192
  warn_usage_percent: 90
  file_path: "data/{recipe}-{run}.csv"
  database: true                     # or { schema: "optical", prefix: "phase_power" }
  api_port: 9000
  record: all
```

Notes:

- `buffer_size` defaults to `4096` and must be between `1` and `1048576` (`2^20`). Values below `64` or not already a power of two are rounded up to the next power of two (at least `64`) with an `[INFO]` notice when the run starts.
- `warn_usage_percent` must be between 1 and 100.
- `file_path` writes CSV rows using recorded `assign` values, see [The data file](#the-data-file).
- `database` writes frames to a dedicated PostgreSQL table and records content-addressed recipe/adapter metadata, see [Database storage](#database-storage).
- `api_port` serves the same task-level frames over HTTP and WebSocket on that port; see [the frame server](api.md).
- `record` can be `all` or an explicit list of `assign` variable names.
- Relative sink paths are resolved from the recipe file directory.

### The data file

`file_path` names the file a run writes its frames to. Each run needs a file of its own:

- A run does not start when its file exists already, so it never overwrites data. Delete the file, or give each run its own name with the placeholders below.
- `{run}` is replaced with the run's 24-character UTC timestamped ID (for example `20261127_032055_123_a4f9`).
- `{recipe}` is replaced with the recipe's file name without its extension.
- Precompile reports any other name in braces, such as `{date}`.
- Directories in the path that do not exist are created.
- A dry run writes no data file.
- YAML reads a value that starts with `{` as a mapping, so quote it: `file_path: "{recipe}-{run}.csv"`.

The run's first lines name the file (`[PLAN] Data file: ...`). In `operord`, the run's record also keeps the recipe and adapters as they were compiled for it; see `run.get` and `run.file` in [the protocol](daemon/protocol.md).

### Database storage

Set `pipeline.database` to write each run's metadata and frames to the PostgreSQL server configured in `config.toml` (see [Settings](config.md#postgresql-storage)). It can be used alone or alongside `file_path` and `api_port`:

```yaml
pipeline:
  record: [measured_voltage, delta]
  database: true
```

Or customize the data schema and table prefix:

```yaml
pipeline:
  record: [measured_voltage, delta]
  database:
    schema: optical        # overrides [database].data_schema for this recipe
    prefix: phase_power    # table name becomes phase_power_<run_id>
```

- **Dual-schema layout**: Metadata, content-addressed SHA-256 snapshots of the exact compiled recipe and adapters, and archived run events are stored in `[database].meta_schema` (default `operor`: tables `recipes`, `adapters`, `runs`, `run_adapters`, `run_events`). Numbered run events (plan, task progress, warnings, errors, summary, and state transitions; excluding high-frequency live ticks) are written asynchronously to `run_events` with plain-text `message`, `level`, `kind`, and raw `payload` JSONB. Each run's frames go into a dedicated unquoted table in `[database].data_schema` (default `runs`, or `pipeline.database.schema`), named `r_<run_id>` or `<prefix>_<run_id>`.
- **Columns**: Every data table starts with `seq bigint primary key` and `recorded_at timestamptz not null`, followed by one column per recorded variable with SQL types inferred from `vars` initial values (`bigint`, `double precision`, `boolean`, or `text`). Recorded variables cannot be named `seq` or `recorded_at`, and column names must be at most 63 bytes.
- **Dry runs and preview**: `--dry-run` and `--preview` never connect to the database.
- **Missing database**: On a real run, if `pipeline.database` is enabled without `[database]` configured, the run fails during setup before opening any instruments.
- The run's plan prints `[PLAN] Database table: <schema>.<table>`, and `run.get` returns it in `database_table`.
