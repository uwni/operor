# Operor [ˈɔpɛrɔr]

**[Oᴘᴇʀᴏʀ](https://en.wiktionary.org/wiki/operor#Latin) Pᴇʀꜰᴏʀᴍꜱ Exᴘᴇʀɪᴍᴇɴᴛᴀʟ Rᴜɴꜱ Oɴ Rᴇꜱᴏᴜʀᴄᴇꜱ**

Operor loads instrument adapters and recipes from YAML, precompiles command templates and expressions, and executes scheduled tasks with optional preview, dry-run, CSV data files, optional PostgreSQL storage, and live frames over HTTP/WebSocket (`api_port`).

## Requirements

- Instruments with VISA interface
- A VISA implementation to talk to instruments at runtime, such as [NI-VISA](https://www.ni.com/en/support/downloads/drivers/download.ni-visa.html) or Keysight IO Libraries[^1]. If it is not installed in a standard location, pass its path with `--visa-lib <path>`.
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

## Quick Start

Preview the bundled example recipe without opening instruments:

```sh
operor run -d test-data/adapters test-data/recipes/phase_power.yaml --preview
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
operor run -d test-data/adapters test-data/recipes/phase_power.yaml
```

## Core Concepts

Operor has two configuration layers:

- Adapters define instrument metadata and command templates in YAML.
- Recipes define instruments, variables, task schedules, expressions, and sinks in YAML.

## Documentation

- [CLI](docs/cli.md): the commands, background runs with `operord`, the web UI, instruments in use, preview and dry-run
- [Settings](docs/config.md): `config.toml`, `--config`, multi-user web access, and optional PostgreSQL storage
- [REPL](docs/repl.md): sending commands to instruments by hand
- [Adapter files](docs/adapters.md): instrument metadata and command templates
- [Recipe files](docs/recipes.md): instruments, variables, tasks, teardown, iterations, expressions and the sampling pipeline
- [The design of operord](docs/daemon.md), its protocol and the web UI

## Examples

Bundled examples live in:

- `test-data/adapters/`
- `test-data/recipes/`

Useful starting points:

- `test-data/recipes/phase_power.yaml`, which uses `test-data/adapters/pm100d.yaml` (Thorlabs PM100D power meter) and `test-data/adapters/pmx.yaml` (Kikusui PMX power supply)
- `test-data/adapters/keysight8163b.yaml`, `keysight_n77xx.yaml` and `santec_tsl210.yaml`
- `test-data/recipes/cross_join_sweep.yaml`, which measures `fake_psu.yaml` at every combination of voltage and current limit (a `cross_join`)
- `test-data/adapters/fake_psu.yaml`, a power supply that the fake VISA library pretends to be, to try the web UI's instrument panels without instruments (see [CONTRIBUTE.md](CONTRIBUTE.md))
