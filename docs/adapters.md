# Adapter Files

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
  serial:
    baud_rate: 115200
    data_bits: 8
    parity: none
    stop_bits: 1
    flow_control: none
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
- `serial` sets optional VISA serial port (`ASRL`) defaults: `baud_rate` (positive integer), `data_bits` (`5`, `6`, `7`, or `8`), `parity` (`none`, `odd`, `even`, `mark`, or `space`), `stop_bits` (`1`, `1.5`, or `2`), and `flow_control` (`none`, `xon_xoff`, `rts_cts`, or `dtr_dsr`). Adapter-level `serial` defaults are ignored when the adapter is opened on a non-serial VISA resource (such as TCPIP, USB, or GPIB), and individual fields can be overridden per instrument in a recipe.
- `write_termination` and `read_termination` have at most 4 bytes. A longer one is an error in the adapter (`termination_too_long`), so runs and the web UI's instrument panels refuse the adapter alike.
