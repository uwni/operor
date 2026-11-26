## Build

Building Operor from source requires Zig 0.17.1 or newer, and Node.js with npm for the web UI, which `zig build` builds in `web/` and embeds in `operor`. Without Node.js, build with `-Dweb=false`; `operor web` then serves a page that says the web UI is missing.

Build the executable:

```sh
zig build
```

The executable is produced at:

```text
zig-out/bin/operor
```

If you build from source and do not install it into `PATH`, run it as `./zig-out/bin/operor`.

After cloning, enable the repository's hooks once:

```sh
git config core.hooksPath .githooks
```

The pre-commit hook refuses files over 5,000 tokens (bytes / 4, about 20 KB), so that no file costs a coding agent more than that to read; split such a file by function. Lock files, generated code, `include/` and `test-data/` are not checked.

Run tests with:

```sh
zig build test
```

Every file with tests must be reached from a test root by a `test { ... }` block without a name: `_ = @import("x.zig");` in it, or `std.testing.refAllDecls(@This());` for the file's `pub const X = @import("x.zig");`. Code that only uses a file does not count. `zig build test` checks this (`src/reach_test.zig`) and names the files that nothing reaches.

`zig build test` does not need Node.js. The web UI is a Svelte app with its own checks:

```sh
cd web
npm ci
npm run check   # types
npm test        # Vitest
```

To try operor without instruments, `zig build fake-visa` builds a fake VISA library into `zig-out/lib/` (`src/visa/fake.zig`): its resources whose names contain `FAKE` are SCPI instruments that remember what they are set to, and `test-data/adapters/fake_psu.yaml` is an adapter for them. Give its path to `operord --visa-lib` or `operor repl --visa-lib`; to try the instrument panels, give `operor web` the same `OPEROR_RUNTIME_DIR` as that `operord` and open `TCPIP0::FAKE-PSU::INSTR` with `fake_psu.yaml`.

The page's protocol types, `web/src/lib/protocol.gen.ts`, are generated from `src/protocol/` by `zig build` (or `zig build web-types`); commit them with the Zig change that caused them. To work on the page with live reloading, run `operor web --port 7070 --no-browser` and `npm run dev` in `web/`, and open the dev server's address with the token `operor web` printed, e.g. `http://127.0.0.1:5173/#token=…`.

## TODO
- [ ] User mannual or documentation
- [ ] Official website
- [ ] Allow `repl` to mount adapters, so that users can call `psu.set_voltage(1.0)` 
- [ ] Add monite/probe mechanism. for monite a time variation of user-specified value (in repl? or recipe?)
- [ ] Run `operord` as a system-wide service (start at boot, without a login) and as a Windows service ([design](docs/daemon/overview.md))
- [ ] Add a run queue to `operord` ([design](docs/daemon/overview.md))
- [ ] Allow remote access: the gateway of `operor web` listening on other addresses with TLS, keeping its token (8.3.2), with file choice limited to a root directory ([design](docs/daemon/overview.md))
- [ ] Give each run a process of its own ([design](docs/daemon/overview.md))