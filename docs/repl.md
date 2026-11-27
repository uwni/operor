# REPL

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

`<name>.write`, `<name>.read`, `<name>.query` and `<name>.set` do the same for the instrument with that name. The first instrument you open is selected. An instrument is open once: `list` and `open` know it whichever address opened it, by the name VISA resolves its addresses to, and `open` refuses that name, or the address it was opened with, in any case. `set` changes `timeout_ms`, `read_termination`, `write_termination`, `query_delay_ms`, `chunk_size`, and for serial (`ASRL`) instruments `baud_rate`, `data_bits` (`5`–`8`), `parity` (`none`, `odd`, `even`, `mark`, `space`), `stop_bits` (`1`, `1.5`, `2`) and `flow_control` (`none`, `xon_xoff`, `rts_cts`, `dtr_dsr`); terminations have at most 4 bytes, written with `\n`, `\r`, `\t` and `\\` for control characters:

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

When `operord` is running, or the service manager starts it on demand, the REPL has `operord` open the instruments, and says so when it starts. Then a run and the REPL never use an instrument at the same time (see [Instruments in use](cli.md#instruments-in-use)), and the instruments are given back when the REPL ends, also when it is killed. `--visa-lib` is ignored then, since `operord` loads VISA itself. Without `operord`, the REPL opens the instruments itself.

The web UI has the same REPL on its REPL page, in a terminal: `operor web` runs it, and `operord` opens the instruments (see [Web UI](cli.md#web-ui)).

Examples:

```sh
# Start disconnected, discover and connect interactively
operor repl

# Connect to a known resource on startup
operor repl -r USB0::0x0957::0x1798::MY12345678::INSTR
```
