## Build

Building Operor from source requires Zig 0.17.1 or newer.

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
- [ ] Add the `operord` daemon so the CLI and a GUI can submit, watch and stop runs ([design](docs/daemon.md)); steps 1 to 3 are done, next is managing instruments (registry, `viLock`, `teardown`, sessions)