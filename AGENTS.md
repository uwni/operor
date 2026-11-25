# operor

Zig 0.17.1 CLI (`operor`) and daemon (`operord`) that run instrument-control recipes over VISA, and a Svelte web UI (`operor web`, sources in `web/`).

- How to use it: README.md and the pages it links in docs/. Build, tests, hooks and the web UI's dev workflow: CONTRIBUTE.md.
- Design of operord, its protocol, instrument handling and the web UI: docs/daemon.md, which lists its parts in docs/daemon/. Read the part you are changing first.
- The `api_port` frame server: docs/api.md.

## Rules

- When the pre-commit hook refuses a commit, split the files it names by function, as its message says, and commit again.
- Before writing a new function or rule, search the project for one that already exists.

## Pitfalls

- Zig 0.17.1: `**` (array repeat) is gone, use `@splat`; struct type info has `field_names`/`field_types`/`field_attrs`, so use `std.meta.fieldNames`.
- Both executables start through `src/process_init.zig`, and tests that run servers use `src/daemon/TestServer.zig`: the Debug allocator's stack traces can swallow `error.Canceled` (docs/daemon/risks.md, section 11).
- What runs print is worded once, in `src/run_messages.zon` and `src/diagnostic_messages.zon`; `operor run` and the web UI both use them, so change the wording there.
- `web/src/lib/protocol.gen.ts` is generated from `src/protocol/` by `zig build`; change the Zig types, never that file, and commit both.
- A Run step's directory argument is cached by its path, not its contents: list each file as an input, and declare each directory with `b.dependOnDirectoryContents`, because Zig caches the configure phase that lists them (`addTreeInputs` in build.zig).
- macOS limits socket paths to 103 bytes; scripts and tests point `OPEROR_RUNTIME_DIR` at a short absolute path.
- `zig build test` does not need Node.js; the page has its own checks (`npm run check`, `npm test` in `web/`).
- Svelte 5: `state[key] = object` (also `??=`) evaluates to the object, not the proxy the state keeps it in; changes to that object never reach the page, so read `state[key]` back before changing it.
