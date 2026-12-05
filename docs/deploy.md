# Deployment

Operor is two programs from the same release: `operor`, the command line, which also serves the web UI, and `operord`, the daemon that runs recipes in the background. This page sets them up in one of two ways:

- [Minimal](#minimal-deployment), on your own computer: the two programs and a VISA library, with no settings file and no database. Enough to run recipes, use the REPL and open the web UI on that computer.
- [Full](#full-deployment), on the lab host, the computer that stays connected to the instruments and that several people use for long measurements. On top of the minimal deployment: an account for the lab, a settings file, a fixed web address with a token for each person, PostgreSQL storage, timing and sleep settings, and upkeep.

## Requirements

- Instruments with a VISA interface.
- A VISA implementation to talk to them, such as [NI-VISA](https://www.ni.com/en/support/downloads/drivers/download.ni-visa.html) or Keysight IO Libraries. Without one, recipes can still be previewed (`--preview`) and dry-run (`--dry-run`), which open no VISA sessions. Operor tries the libraries in this table; to load another one, pass `--visa-lib <path>` or set `visa_lib` in the [settings](config.md).

  | Platform | Library loaded by default |
  |---|---|
  | macOS | `/Library/Frameworks/VISA.framework/VISA` |
  | Linux | `libvisa.so`, then `libvisa.so.0` |
  | Windows | `visa64.dll`, then `visa32.dll` |

- macOS, Linux, or Windows 10 version 1803 or later.
- A recent browser for the web UI.

## Minimal deployment

Everything keeps its default: `operord` starts when a command needs it and exits when idle, the web UI can only be opened on this computer and gets a new token at every start, and nothing is stored in a database.

### Install

Linux or macOS:

```sh
curl -fsSL https://raw.githubusercontent.com/uwni/operor/main/install.sh | sh
# or, with wget
wget -qO- https://raw.githubusercontent.com/uwni/operor/main/install.sh | sh
```

> [!NOTE]
> macOS may show a Gatekeeper warning because the programs are not signed or notarized. If it does, allow them in **System Settings -> Privacy & Security**.

Windows:

```powershell
powershell -ExecutionPolicy Bypass -NoProfile -Command "iwr https://raw.githubusercontent.com/uwni/operor/main/install.ps1 | iex"
```

The script installs `operor` and `operord` of the latest release into one directory, and prints how to add it to `PATH` if it is not there yet:

| Platform | Directory | Options |
|---|---|---|
| Linux, macOS | `~/.local/bin` if it exists, else `/usr/local/bin` if you can write to it, else `~/.local/bin` | `--to <dir>`, `--version <tag>` |
| Windows | `%LOCALAPPDATA%\Programs\operor` | `-To <dir>`, `-Version <tag>` |

On Linux and macOS the script then runs `operor daemon install`, after which systemd or launchd starts `operord` whenever a command or the web UI needs it ([background runs](cli.md#background-runs-with-operord)). On Linux this asks for your `sudo` password once, so that runs can raise the priority of their sampling ([details](cli.md#scheduling-priority-and-sleep-prevention)). If this step fails, for example on a Linux without systemd, the programs are installed all the same: `operor run` does not need `operord`, and `operor daemon install` can be run again later. On Windows nothing is registered; `operor` starts `operord` itself.

To build from source instead, see [CONTRIBUTE.md](../CONTRIBUTE.md).

### Install VISA

Install NI-VISA or Keysight IO Libraries, unless you only preview and dry-run recipes.

### Check

```sh
operor --help   # the first line names the version
operor repl     # then `list` shows the instruments that VISA finds
operor web      # opens the web UI in your browser; Ctrl-C stops it
```

Then try the [Quick Start](../README.md#quick-start), whose examples are in `test-data/` of the repository.

### Upgrade and uninstall

- To upgrade, run the install script again. On Linux and macOS it stops an `operord` of the old version, unless that one has runs in progress: then it keeps the old version until it exits, and `operor daemon status` shows both versions meanwhile. On Windows, run `operor daemon stop` and close `operor web` first, because Windows cannot replace a program that is running.
- To uninstall, run `operor daemon uninstall` (Linux, macOS) and delete `operor` and `operord`. Run records, the log and the settings stay in the directories listed under [background runs](cli.md#background-runs-with-operord) and in [settings](config.md); delete them too to remove everything.

## Full deployment

For the lab host. Each step builds on the [minimal deployment](#minimal-deployment).

### 1. A lab account

`operord` serves only the user who started it: its socket is in a directory that no other user can open. Instruments, runs and the web UI are therefore shared through one account. Create one for the lab, called `lab` below, and install and use operor as `lab`: the programs, the settings, the recipes and adapters, the run records and the data all belong to it. People use the web UI with tokens of their own (step 4); for the command line, log in as `lab`.

`operord` and `operor web` end with the session of `lab`, so keep it running:

- Linux: `sudo loginctl enable-linger lab`. systemd then starts the user instance of `lab`, with the socket of `operord`, at boot, and keeps it after logout.
- Windows and macOS: keep `lab` logged in, and lock the screen instead of logging out. After the computer restarts, someone has to log in as `lab` again, unless it logs in automatically.

On Linux, install in a login session of `lab`, logging in directly or over SSH: `operor daemon install` needs the user's systemd instance, which `sudo -u lab` does not reach.

### 2. Install

Install as in the [minimal deployment](#install), as `lab`, but name the release, so that the lab upgrades when it chooses to (step 7) and all its computers run the same version. Replace `<tag>` with a tag from the repository's Releases page:

```sh
curl -fsSL https://raw.githubusercontent.com/uwni/operor/main/install.sh | sh -s -- --version <tag>
```

```powershell
iwr https://raw.githubusercontent.com/uwni/operor/main/install.ps1 -UseBasicParsing -OutFile install.ps1
powershell -ExecutionPolicy Bypass -NoProfile -File install.ps1 -Version <tag>
```

If the host has no internet access, download `operor-<tag>-<target>.zip` from the Releases page on another computer, where `<target>` is one of `x86_64-windows`, `aarch64-windows`, `x86_64-linux-musl`, `aarch64-linux-musl`, `x86_64-macos` and `aarch64-macos`. Unzip `operor` and `operord` into the same directory on `PATH`, and on Linux and macOS run `operor daemon install`. On macOS, first remove the quarantine flag of the download: `xattr -d com.apple.quarantine operor operord`.

Then install VISA, and check with `operor repl` and `list` that it finds every instrument of the lab. If operor does not find the VISA library, set `visa_lib` in step 3.

### 3. Settings file

Write the lab's settings into `config.toml` at its default path for the platform ([Settings](config.md)), where `operor` and `operord` find it without `--config`. For example:

```toml
recipe_dir = "/home/lab/operor/recipes"    # where the web UI's Recipes page starts
adapter_dir = "/home/lab/operor/adapters"  # adapters for run, submit and the web UI
# visa_lib = "/opt/visa/libvisa.so"        # only if operor does not find VISA

[web]
port = 7070

[[web.users]]
user = "alice"
token = "<token of alice>"
role = "admin"

[[web.users]]
user = "bob"
token = "<token of bob>"

[database]
url = "postgresql://operor:<password>@127.0.0.1:5432/measurements"
```

- Steps 4 and 5 explain `[web]` and `[database]`. [Settings](config.md#settings-reference) lists the rest, such as `state_dir` to keep the run records on another disk.
- On Windows, write paths in single quotes, which TOML takes literally: `recipe_dir = 'D:\lab\recipes'`.
- The file holds the tokens and the database password. On Linux and macOS, make it readable only by `lab` with `chmod 600 config.toml`; on Windows it is in the profile of `lab`, which only `lab` and administrators can read.
- Settings are read when the programs start. After a change, run `operor daemon stop`, so that the next command starts `operord` with the new file, and restart `operor web`. Admins can also edit the file on the web UI's Settings page; the same restart applies.
- `operor daemon status` names the settings file that `operord` read and its database.

### 4. Web UI for several people

With `web.port` and `[[web.users]]`, `operor web` keeps the same address and accepts each person's token, instead of a new random token at every start ([multi-user web access](config.md#multi-user-web-access)):

- Make each token at least 16 characters long, from letters, digits and `._~-`, for example with `openssl rand -hex 16` or a password manager.
- Each person opens `http://127.0.0.1:7070/#token=<their token>` once. The browser keeps the token, so `http://127.0.0.1:7070/` is enough afterwards.
- `role = "admin"` can manage every run and edit the settings. `"user"`, the default, sees all runs and can stop or remove their own.
- In this mode `operor web` prints the address and does not open a browser.

`operor web` listens only on `127.0.0.1`, so the page opens on the lab host itself. To open it on another computer, forward the port over SSH and open `http://127.0.0.1:7070/` there while the connection lasts:

```sh
ssh -L 7070:127.0.0.1:7070 <user>@<lab host>
```

Use the same port number on both sides: the page answers only requests for `127.0.0.1:<its port>` or `localhost:<its port>`. A Windows host needs the OpenSSH server, an optional feature of Windows 10.

[Settings](config.md#multi-user-web-access) also describes `web.trusted_user_header`, for a reverse proxy that signs people in and passes their names in a header. The gateway then takes that header from anything that connects to its port, so use it only on a host where every program and every account may act as any member of the lab.

`operor web` runs in the foreground and stops with its terminal. To keep the page up, have the system start it:

- Linux: a systemd user unit, `~/.config/systemd/user/operor-web.service`, with the path of your `operor`:

  ```ini
  [Unit]
  Description=operor web UI
  Requires=operord.socket
  After=operord.socket

  [Service]
  ExecStart=%h/.local/bin/operor web --no-browser
  Restart=on-failure

  [Install]
  WantedBy=default.target
  ```

  ```sh
  systemctl --user daemon-reload
  systemctl --user enable --now operor-web.service
  ```

  With lingering (step 1), it starts at boot.

- Windows: a shortcut in the Startup folder of `lab` (type `shell:startup` in the Run dialog), with the target `"%LOCALAPPDATA%\Programs\operor\operor.exe" web`. Its console window opens at login; closing it stops the page, not the runs.

- macOS: a launch agent, `~/Library/LaunchAgents/lab.operor-web.plist`, with the path of your `operor`:

  ```xml
  <?xml version="1.0" encoding="UTF-8"?>
  <!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
  <plist version="1.0">
  <dict>
    <key>Label</key>
    <string>lab.operor-web</string>
    <key>ProgramArguments</key>
    <array>
      <string>/Users/lab/.local/bin/operor</string>
      <string>web</string>
      <string>--no-browser</string>
    </array>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
  </dict>
  </plist>
  ```

  ```sh
  launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/lab.operor-web.plist
  ```

Recipes with `pipeline.api_port` serve their live frames on `127.0.0.1` as well ([the frame server](api.md)). To let other computers read them, set `host = "0.0.0.0"` under `[api]`. The frame server asks for no token: anyone on the network can then read the frames.

### 5. PostgreSQL

Recipes with `database` in their `pipeline` store each run's metadata, events and frames in PostgreSQL ([database storage](recipes.md#database-storage)), where runs can be queried together. To set it up:

1. Run PostgreSQL on the lab host, or on a server in the lab's network. Operor connects without TLS ([PostgreSQL storage](config.md#postgresql-storage)), so a server elsewhere needs a trusted network or an SSH or WireGuard tunnel.
2. Create a role and a database that it owns. Operor creates its schemas and tables itself.

   ```sql
   CREATE ROLE operor LOGIN PASSWORD '<password>';
   CREATE DATABASE measurements OWNER operor;
   ```

3. Put the database's address under `[database]` in `config.toml` (step 3), with special characters in the password percent-encoded, and run `operor daemon stop`.
4. Make a short real run of a recipe with `database: true`; dry runs do not connect. The run's plan names its table: `[PLAN] Database table: runs.r_<run id>`.

`operord` starts even when the database cannot be reached. Only runs that use it fail, until it is back.

### 6. Timing and sleep

Real runs raise the priority of their sampling thread, and on macOS and Windows keep the computer from going to sleep while idle ([details](cli.md#scheduling-priority-and-sleep-prevention)). A restart of the computer ends the runs in progress. On the lab host, also:

- Linux: make sure the priority can be raised. `operor daemon install` arranges it with `sudo`; where it could not, runs print `could not raise sampler thread priority`, and the details above show the manual steps. Turn off automatic suspend, for example with `sudo systemctl mask sleep.target suspend.target hibernate.target hybrid-sleep.target`.
- Windows: set the power plan to never sleep, and set the active hours of Windows Update, or pause updates, so that it does not restart the computer during a measurement.
- macOS: closing the lid, a low battery or choosing Sleep still put the Mac to sleep. Keep it on power.

### 7. Upkeep

- Upgrade when no run is in progress (`operor ps`). On Windows, first run `operor daemon stop` and close `operor web`, because Windows cannot replace a program that is running. Install the new release as in step 2, then restart `operor web` (on Linux, `systemctl --user restart operor-web`). `operor daemon status` shows the version of `operord`.
- Run records stay until they are deleted. Delete old ones with `operor rm <run>...` or in the web UI: at a few thousand records, `operor ps` and the runs page can no longer list them. Deleting a record keeps the run's data file and database table.
- `operord.log` rotates itself at 10 MiB, keeping one older file.
- Back up the data files of the recipes, the database (`pg_dump`), the run records (`runs/` in the directory listed under [background runs](cli.md#background-runs-with-operord), each with the recipe and adapters as they ran), `recipe_dir`, `adapter_dir` and `config.toml`.

### Check

After restarting the lab host:

- `operor daemon status` names the version, the settings file and the database.
- The page opens on another computer through the SSH tunnel, with the token of an admin and with that of a user.
- A recipe dry-runs from the web UI, and a short real run writes its data file and its database table.
