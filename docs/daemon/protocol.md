# 5. 通信协议

属于 [operord 设计](../daemon.md)。

## 5.1 传输与目录

使用 Unix domain socket，只允许同一个用户连接。

| 平台 | `operord.sock`、`operord.lock` | `operord.log` | 运行记录 |
|---|---|---|---|
| macOS | `~/Library/Application Support/operor/` | `~/Library/Logs/operor/` | `~/Library/Application Support/operor/runs/` |
| Linux | `$XDG_RUNTIME_DIR/operor/`，未设置时用 `/tmp/operor-<uid>/` | `${XDG_STATE_HOME:-~/.local/state}/operor/` | 同日志目录下的 `runs/` |
| Windows | `%LOCALAPPDATA%\operor\` | 同左 | 同左，`runs\` |

- 目录由 `protocol.paths.runtimeDir` 决定，优先级为环境变量（`OPEROR_RUNTIME_DIR` / `OPEROR_STATE_DIR`）> `config.toml`（`runtime_dir` / `state_dir`，见 [Settings](../config.md)）> 平台目录（known-folders：macOS、Linux 用它的 `runtime`，Windows 用 `local_configuration`，因为它在 Windows 上的 `runtime` 是 `%LOCALAPPDATA%\Temp`，可能被磁盘清理清空）。operord 和客户端用同一个函数，所以总能找到对方。
- Unix socket 连接建立时，operord 通过 `getpeereid`（macOS/BSD）或 `SO_PEERCRED`（Linux）读取对端 OS 用户名作为默认身份（`src/daemon/peer_user.zig`）。
- 目录以 0700 创建；已经存在的目录也会改成 0700。只有属主能改权限，改不了就说明目录属于别人，operord 拒绝启动，这一步同时就是属主检查。Windows 的 `%LOCALAPPDATA%` 默认只有当前用户能访问。因此本机通信不需要 token。
- 环境变量 `OPEROR_RUNTIME_DIR` 可以覆盖 socket 和锁的目录，`OPEROR_STATE_DIR` 可以覆盖日志和运行记录的目录（日志在它里面，运行记录在它的 `runs/` 里），测试时都指向临时目录。日志和运行记录的平台目录同样用 known-folders 查：它的 `logs` 在 macOS 上是 `~/Library/Logs`，在 Linux 上是 `$XDG_STATE_HOME`；运行记录在 macOS 上放在 `data`（`~/Library/Application Support`），Windows 上两者都用 `local_configuration`（known-folders 在 Windows 上的 `logs` 也是 `Temp`）。这些函数都在 `protocol.paths` 里。
- 这两个环境变量都必须是绝对路径，相对路径直接报错（和 XDG 对 `XDG_*` 变量的要求一样）：operord 和客户端的工作目录不同，由服务管理器启动时更是如此，相对路径对两边的含义不一样。
- socket 路径有长度上限（macOS 103 字节，Linux 107 字节）。超出时报错，并提示用 `OPEROR_RUNTIME_DIR` 换一个短路径。

Windows 10 从 1803（`win10_rs4`）开始支持 AF_UNIX，`build.zig` 在未指定 Windows 最低版本时自动将其提升到 `win10_rs4`（覆盖仍在支持期内的 LTSC 2019/2021）。

## 5.2 消息格式

JSON-RPC 2.0，每行一条 JSON，用 serde 编解码。单行上限 1 MiB，超出就断开连接；operord 自己的结果超过上限时不发出去，改为回复 `internal_error`，这个请求开始的订阅也随之取消。请求的 `id` 必须是整数。调试时可以用 `socat - UNIX-CONNECT:<socket 路径>` 手动发请求。

解码分两步：先读出 `jsonrpc`、`id`、`method` 和 `error`，判断是请求、通知还是响应，再按方法把整条消息解码成对应的类型。这样 `params` 不用先存成动态的 JSON 值。

请求和响应：

```json
→ {"jsonrpc":"2.0","id":1,"method":"run.start","params":{"adapter_dir":"/abs/adapters","recipe":"/abs/r1.yaml","dry_run":true}}
← {"jsonrpc":"2.0","id":1,"result":{"run":"20261127_032055_123_a4f9"}}
```

订阅后由 operord 主动推送（JSON-RPC notification，没有 `id`）：

```json
← {"jsonrpc":"2.0","method":"run.event","params":{"run":"20261127_032055_123_a4f9","seq":4,"event":{"type":"task","data":{"index":1,"name":"sweep"}}}}
← {"jsonrpc":"2.0","method":"run.frames","params":{"run":"20261127_032055_123_a4f9","dropped":0,"frames":[{"fields":[{"name":"voltage","value":"1.230"}]}]}}
← {"jsonrpc":"2.0","method":"run.updated","params":{"run":{"id":"20261127_032055_123_a4f9","status":"running", …}}}
← {"jsonrpc":"2.0","method":"run.removed","params":{"run":"20261127_032055_123_a4f9"}}
```

- 事件是 `{"type": <种类>, "data": <内容>}`。内容本身是 union 的（`warning`、`setup_error`、`run_error`，以及诊断的 `message`），用 `kind` 字段区分：`{"type":"warning","data":{"kind":"buffer_usage_high","percent":92}}`。
- 运行 ID 是 24 字符的 UTC 毫秒时间戳加 4 位随机十六进制，如 `20261127_032055_123_a4f9`：按字典序即按时间排序，文件系统安全。
- 帧的 JSON 结构沿用 `docs/api.md`：这里和 `api_port` 服务用同一个函数把帧转成 `api.Frame`（`src/executor/pipeline/frame.zig` 的 `toApi`）。等有基准数据证明 JSON 是瓶颈，再考虑二进制编码。

## 5.3 方法

除 `hello`、`daemon.status` 和 `daemon.shutdown` 外，所有方法都要求连接上先做过成功的 `hello`。后两者不论双方的协议版本是否相同都能用，所以客户端总能看到正在运行的是哪个 operord，并把它关掉（比如升级之后）；它们的参数和返回以后只能增加带默认值的字段。路径参数必须是绝对路径。

| 方法 | 参数 | 返回 | 说明 |
|---|---|---|---|
| `hello` | `protocol`、`client`、`user`（可选）、`role`（可选，默认 `user`） | `protocol`、`version`、`pid`、`user`、`role` | 协议版本不同时返回 `protocol_mismatch`。本机客户端省略 `user`/`role` 时默认采用对端 OS 用户名和 `admin`；经 `operor web` 转发的连接由网关强制覆写为已鉴权用户的身份与角色 |
| `daemon.status` | — | `version`、`protocol`、`pid`、`started_at`、`active_runs`、`clients`、`log_file`、`settings_file`、`database` | 不要求 `hello` |
| `daemon.shutdown` | `cancel_runs`（默认 false） | `{}` | 不要求 `hello`。有进行中的运行且 `cancel_runs` 为 false 时返回 `run_active`；响应发出后 operord 开始关闭 |
| `resources.list` | — | `resources` | VISA 找到的仪器，每台是 `address`（VISA 列出的地址）、`canonical`（规范名，同 `session.open` 返回的）和可选的 `owner`（当前占用该仪器的运行或会话的属主）；加载不了 VISA 时返回 `setup_failed` |
| `adapters.describe` | `adapter_dir` | `adapters`、`events` | 目录里每个 adapter（`.yaml`、`.toml`，按文件名）的说明、版本、厂商、型号和命令。命令按 adapter 里的顺序，参数按在模板里出现的顺序，带类型、能否省略、默认值（和 `session.call` 的参数同形，如 `{"list": [{"string": "a,b"}, {"float": 1.0}]}`，值的类型照 adapter 里写的）和 `option` 的选项，还有 `read` 的形状。解析不了的 adapter、预编译会拒绝的命令不列出，诊断放在 `events`；目录打不开时返回 `setup_failed` |
| `recipe.preview` | `adapter_dir`、`recipe`、`source`（可选） | `text`、`events`、`outline` | 对应 `operor run --preview`；给出 `source` 时编译这段内容而不读文件，`recipe` 仍用来解析相对路径和标注诊断，编辑器用它检查还没保存的内容；`events` 是预编译时的警告，`outline`（`src/protocol/outline.zig`）是预编译看到的结构：每个任务的 `iter`（含默认值）与 `cross_join`（各轴变量名、值个数、`${...}` 引用与组合数）、每步按 `diagnostic.Context` 同形路径标注的仪器/命令拆分、分配与读取的变量（含对象结果 `<assign>.<字段>`、连线建议与 `${...}` 表达式解析）、并行组嵌套规则、变量提示与仪器命令的 `call` 写法。预编译失败返回 `setup_failed` 时，只要文档能解析，`error.data.outline` 仍带回已识别的结构 |
| `run.start` | `adapter_dir`、`recipe`、`dry_run`（默认 false）、`note`（可选） | `run` | 准备失败时返回 `setup_failed`，原因在 `error.data.events`。数据文件（`file_path` 填好占位符后）已经存在时是 `setup_error` 的 `data_file_exists`（`path`），建不了时是 `data_file`（`path`、`err`）；`pipeline.database` 启用但宿主未提供存储后端时是 `database_not_configured`，SQLite 准备失败时是 `database` |
| `run.list` | — | `runs` | 每项是 `id`、`status`、`adapter_dir`、`recipe`、`dry_run`、`created_at`、`finished_at`、`err`、`owner`、`note`、`archived`、`missing_frames`、`storage_incomplete`、`packaging`、`backup` |
| `run.get` | `run` | `run`、`columns`、`frame_count`、`latest_frame`、`summary`、`data_file`、`database_file`、`archive_file`、`archive_error`、`files` | `summary` 在运行结束后才有。`data_file` 是运行写帧的文件，`database_file` 是 SQLite 文件路径（未启用数据库或 dry run 时为 null）。`files` 是运行目录里留存的文件名：`recipe/<文件名>` 和每个用到的 adapter 的 `adapters/<文件名>`（见 5.4） |
| `run.cancel` | `run` | `{}` | 幂等；运行带有 `owner` 时，仅属主本人或 `admin` 角色可取消，否则返回 `permission_denied` |
| `run.subscribe` | `run`、`from_seq`（默认 1）、`frames`（默认 false） | `seq` | 之后推送 `run.event`；`frames` 为 true 时还推送 `run.frames`。同一连接重复订阅返回 `already_subscribed` |
| `run.unsubscribe` | `run` | `{}` | 没订阅也不报错；连接断开时自动取消 |
| `run.file` | `run`、`name` | `data` | 读 `run.get` 的 `files` 里列出的文件，别的返回 `invalid_params` |
| `run.data` | `run`、`source`（`auto`/`database`/`csv`）、`offset`、`limit`（≤2000）、`stride` | `source`、`location`、`columns`、`rows`、`total_rows`、`offset`、`stride`、`truncated`、`available_sources` | 分页或抽样读回运行持久化的 CSV 或 SQLite 数据行（按字节预算截断） |
| `run.archive` | `run`、`archived`（默认 true）、`retry`（默认 false） | `{}` | 归档前校验 ZIP，成功后删除活动目录。解档时先在临时目录解压，再恢复活动目录。传入 `retry: true` 可重试失败的打包或备份任务、广播 `run.updated`；未结束返回 `run_active`，非属主/管理员返回 `permission_denied` |
| `run.remove` | `run` | `{}` | 只能删除已结束的运行，否则返回 `run_active`；同时删除它在磁盘上的记录。运行带有 `owner` 时，仅属主本人或 `admin` 可删除，否则返回 `permission_denied`。运行刚停下、还在记录结果时，等记录完再删 |
| `runs.subscribe` | — | `runs` | 和 `run.list` 的返回相同。之后有运行新增或状态改变时推送 `run.updated`，删除时推送 `run.removed`；连接断开时取消。响应总是先于第一条通知，列表之后的变化都会推送；同一个运行连续变化几次时，可能只推送最后的状态。同一连接重复订阅返回 `already_subscribed`。结果太长、发不出去时（见 5.2），订阅随之取消 |
| `session.open` | `resource`、`adapter_dir`、`adapter`（可选）、`settings`（可选） | `session`、`canonical`、`owner` | 打开交互会话（第 7 节）：先占用仪器，再加 VISA 独占锁。`canonical` 是占用时用的规范名（第 7 节），同一台仪器的各种写法都得到它，客户端用它认出自己已经打开的仪器。仪器被运行或别的会话占用时返回 `instrument_in_use`，打不开（包括被别的程序锁住）时返回 `instrument_error`，加载不了 VISA 时返回 `setup_failed`。带 adapter（`adapter_dir` 里的文件名，同 recipe 的 `adapter`）时按它的 `instrument` 设置终止符、超时、串口默认值等，`settings` 可在打开时覆盖它们，之后可以 `session.call`；adapter 加载不了时返回 `setup_failed`，`error.data.events` 说明原因，比如终止符超过 4 字节（`termination_too_long` 诊断，运行也一样拒绝这个 adapter）。会话属于这个连接，连接断开时自动关闭 |
| `session.close` | `session` | `{}` | 关闭会话，归还仪器 |
| `session.set` | `session`、`settings` | `{}` | 只改 `settings` 里给出的：`timeout_ms`、`read_termination`、`write_termination`、`query_delay_ms`、`chunk_size`，以及串口（`ASRL`）参数 `baud_rate`、`data_bits`、`parity`、`stop_bits`、`flow_control`；终止符最多 4 字节，非串口资源设置串口参数返回 `instrument_error` |
| `session.write` | `session`、`data` | `{}` | 发送 `data`，后面跟上写终止符 |
| `session.read` | `session` | `data` | 读一个响应，去掉读终止符 |
| `session.query` | `session`、`data` | `data` | 写、等 `query_delay_ms`、再读 |
| `session.call` | `session`、`command`、`args`（默认没有） | `value` | 发送 adapter 的命令，有 `read` 时读回并解析。`args` 是 `{"name": …, "value": {"scalar": {"float": 1.5}}}` 这样的常量（列表参数用 `"list"`），检查、默认值和格式化都和 recipe 的 `args` 一样。`value` 是 `{"scalar": …}`、`{"list": […]}` 或 `{"object": [{"name": …, "value": …}]}`，每个值是 `{"int": 1}`、`{"float": 2.5}`（NaN 和无穷大是 null）、`{"bool": true}` 或 `{"string": <data>}`；没有 `read` 时是 null。会话没带 adapter、没有这个命令时返回 `invalid_params`；参数不对时也是 `invalid_params`，`error.data.events` 是诊断；响应和 `read` 对不上时返回 `response_mismatch` |

时间都是 Unix 毫秒。会话收发的 `data` 是 `{"text": "*IDN?"}` 或 `{"base64": "IzE0AP+AAQ=="}`：JSON 字符串只能装文本，不是合法 UTF-8 的字节（比如波形的二进制块）用 base64。operord 返回的数据能当文本时总是用 `text`。

错误码沿用 JSON-RPC 的 `-32700`、`-32600`、`-32601`、`-32602`、`-32603`，operord 自己的在 `-32000` 到 `-32099` 之间：

| 代码 | 名字 | 含义 |
|---|---|---|
| -32000 | `hello_required` | 第一条请求不是 `hello` |
| -32001 | `protocol_mismatch` | 协议版本不同 |
| -32002 | `run_not_found` | 没有这个运行 |
| -32003 | `run_active` | 运行还没结束，或者还有运行在进行 |
| -32004 | `setup_failed` | 准备运行或预编译失败，`error.data.events` 是 `operor run` 会打印的那些事件；`recipe.preview` 失败但文档已解析时，`error.data.outline` 带回 recipe 的结构 |
| -32005 | `already_subscribed` | 这个连接已经订阅了这个运行 |
| -32006 | `session_not_found` | 这个连接上没有这个会话 |
| -32007 | `instrument_in_use` | 仪器被运行或别的会话占用，消息里写明是谁 |
| -32008 | `instrument_error` | VISA 打不开仪器（包括被别的程序锁住），或者读写失败、超时；消息里写明原因 |
| -32009 | `response_mismatch` | `session.call` 读回的响应和命令的 `read` 对不上；消息里引用响应 |
| -32010 | `permission_denied` | 当前用户无权取消、归档或删除他人属主的运行 |

## 5.4 事件日志与重连

- 每个运行的事件从 1 开始按顺序编号（`EventLog`）。运行准备好、拿到 ID 和目录之后，事件逐条追加到 `runs/<id>/events.jsonl`，每行就是承载它的 `run.event` 通知的参数，和 `operor attach --json` 打印的完全一样。准备阶段的事件（预编译的警告、`plan`）先留在内存里，拿到目录时一起写入。订阅者从文件读回事件，所以长时间的运行（比如每条命令一个事件的 dry-run）不会占满 operord 的内存。
- `live` 事件只保留最新一条，不编号（推送时 `seq` 为 null），也不落盘。订阅者只收到它还没看到的最新值；运行结束后不再推送 `live`。
- 订阅时带上 `from_seq`：operord 先补发 `seq ≥ from_seq` 的事件（每批最多 256 条），再接着推送新事件，不重复、不遗漏。`run.subscribe` 的响应总是先于该订阅的第一条通知到达。
- 每个订阅有一个推送任务，它用自己的文件句柄、按自己的进度读事件日志，只读到已经完整写入的行为止，所以读得慢的客户端只是落后，不会丢事件，也不影响运行和其他客户端。文件里的行原样拼进通知（`rpc.notificationStart`），不再解析和重新编码。
- 数据帧只推送实时数据，不回放。完整数据保存在外部 CSV（`file_path`）或本运行的 SQLite 文件（`runs/<id>/run.sqlite`）里，历史数据可通过 `run.data` 分页或按步长抽样读回。客户端重连后先用 `run.get` 拿最新一帧作为快照。帧推送使用 4.5 的订阅，客户端读得太慢时丢帧，丢了多少在 `dropped` 里。
- `runs/<id>/run.json` 就是 `run.get` 的返回值：运行开始时写一次，结束时再写一次，每次整份替换（`createFileAtomic`），不会留下写了一半的文件。
- 运行准备好之后、写 `run.json` 之前，operord 把编译这次运行用的 recipe 和 adapter 原文存进运行目录：`runs/<id>/recipe/<文件名>`、`runs/<id>/adapters/<文件名>`（`src/daemon/Runs/snapshot.zig`）。原文来自预编译读到的那一份（`PrecompiledRecipe.source` 和 `adapter_sources`，只含用到的 adapter），所以就是这次运行编译的内容，之后改了 recipe 或 adapter 也看得到运行当时用的是什么。文件名列在 `run.json` 的 `files` 里，operord 重启后也在；`run.file` 只读这些文件。adapter 的文件名相同时只留第一个。
- 事件和 `run.get` 的结果后来加了字段（`summary` 的 `max_usage_percent`、`current_usage_percent`，`teardown_timed_out` 的 `limit_s`），协议里它们都是必有的。之前的 operord 写下的记录没有，由 operord 读回时补上，只在 `src/daemon/stored.zig` 这一处：`run.json` 读的时候补；事件日志的行原样发给订阅者，所以启动时读回日志（本来就逐行数），`summary` 和 `run_error` 的行缺字段时，把整个文件补好后替换一次（`createFileAtomic`），以后不用再补；别的行按事件的类型略过，不解析。百分比和运行时一样用 `usagePercent` 算，时限是当时的 20 秒。客户端因此不用自己补，`operor attach` 和页面对同一条旧记录打印的一样。
- 运行记录一直保留，直到客户端用 `run.remove`（`operor rm`）删除；operord 退出后也还在。运行结束后，后台打包任务在无活动运行时自动生成完整 ZIP（`runs/<id>.zip`），并在配置了 `backup_dir` 时复制校验备份；`runs/index.sqlite` 缓存已归档运行的清单与重试次数，损坏时自动轮换并从活动目录和 ZIP 重建。`run.remove` 会删除活动目录（含 `run.sqlite`）、本地 `<id>.zip` 和索引记录，但不删外部 CSV（`file_path`）及 `backup_dir` 中的独立备份。
- `run.json` 里的状态还没结束，说明上一个 operord 在运行途中停掉了（崩溃、被 kill、断电，或关闭时 30 秒内没停下）。这样的运行读回时记为 `failed`，错误名 `OperordExited`，结束时间取事件日志最后一次写入的时间；事件日志里写了一半的最后一行被截掉，末尾补上这个终态，所以 attach 照样能正常结束。该运行启用了 SQLite（`database_file` 非空）时，启动清理还会对 `run.sqlite` 执行 `PRAGMA integrity_check` 并尝试把其中 `run` 表的状态标成 `failed`。
- 运行 ID 的 4 位随机十六进制与已有记录重名时重新生成（创建目录失败即重名）。

## 5.5 路径

operord 的工作目录和客户端不同，客户端发送前把 recipe 路径和适配器目录转成绝对路径，operord 拒绝相对路径。`file_path` 本来就相对 recipe 所在目录解析（`Run.zig` 的 `resolveConfiguredPath`），recipe 路径是绝对路径时不受影响。因此 `operor submit` 打印的诊断里是 recipe 的绝对路径，而 `operor run` 打印的是命令行上给的路径。
