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

Run tests with:

```sh
zig build test
```

`zig build test` does not need Node.js. The web UI is a Svelte app with its own checks:

```sh
cd web
npm ci
npm run check   # types
npm test        # Vitest
```

The page's protocol types, `web/src/lib/protocol.gen.ts`, are generated from `src/protocol/` by `zig build` (or `zig build web-types`); commit them with the Zig change that caused them. To work on the page with live reloading, run `operor web --port 7070 --no-browser` and `npm run dev` in `web/`, and open the dev server's address with the token `operor web` printed, e.g. `http://127.0.0.1:5173/#token=…`.

## TODO
- [x] Fancy command line output
- [ ] User mannual or documentation
- [ ] Official website
- [x] `repl list` shows the connecting status.
- [x] Allow `repl` to connect multiple devices simultiniously
- [ ] Allow `repl` to mount adapters, so that users can call `psu.set_voltage(1.0)` 
- [x] Add a `description` field to adapter command schema
- [x] Change `recipe.step` schema from 
  ```yaml
  call: set
          instrument: d1
  ```
  to
  ```yaml
  call: d1.set
  ```
- [x] Allow `repl` to set instrument environment config (termination, etc.)
- [x] Allow recipe variables of lists. and define `len` built-in function, `arr[ ]` index syntax
- [ ] Add monite/probe mechanism. for monite a time variation of user-specified value (in repl? or recipe?)
- [ ] Support Cartesian product (like matrix in github CI)
- [ ] Add the `operord` daemon so the CLI and a web UI can submit, watch and stop runs ([design](docs/daemon.md)); steps 1 to 4 are done; of the web UI (`operor web`), the runs pages are done, the recipe flowchart and the instrument panels are next