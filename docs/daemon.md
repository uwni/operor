# operord 设计

状态：第 1 步（core 改造）和第 2 步（前台运行的 operord 和协议）已实现（2026-11-19）；第 3 步起尚未实现。第 2 节描述的是改造前的代码，行号对应当时的版本。

operord 是 operor 的 daemon（常驻后台进程），是一个单独的可执行文件。`operor` 命令行和 GUI 都是它的客户端。

## 1. 背景

operor 现在是一次性的 CLI：`operor run` 在自己的进程里预编译 recipe、打开仪器、执行任务，跑完就退出。接下来要加 GUI，并且要求 GUI 崩溃或被关掉时，正在进行的测量不受影响。

所以 GUI 和测量必须在不同的进程里。也因此不做 liboperor 动态库：库会被加载进 GUI 进程，GUI 一崩溃，测量也跟着结束。

方案是由常驻的 operord 管理所有运行，客户端通过 IPC 连接它。和"每次运行单独起一个后台进程"相比，operord 还能统一管理仪器（两个运行不会抢同一台仪器），允许多个客户端同时查看同一个运行，以后也方便加运行队列。

目标：

- 客户端断开、崩溃、重启都不影响运行，重新连上后能补齐中间错过的事件。
- `operor run` 的行为不变，脚本和 CI 照常使用。
- 不接仪器也能测试（dry-run）。
- 客户端处理得慢，不会拖慢采样。

这一版不做：跨机器远程访问、运行队列、安装为系统服务、每个运行一个子进程。

## 2. 改造前的现状

| 位置 | 现在的做法 | operord 需要的改变 |
|---|---|---|
| `src/executor/execute.zig:13` `execute()` | 一次调用做完所有事：加载 VISA、预编译、打开仪器、启动流水线和采样线程、每隔 `monitor_interval_ns` 检查一次并输出警告、join、输出汇总。调用方一直阻塞到运行结束。 | 需要一个运行句柄，能在其他线程查询状态、取消、等待结束。 |
| `src/executor/scheduler.zig:11` `stop_requested` | 进程级全局变量。SIGINT 处理函数（只在非 Windows 平台安装）和帧缓冲溢出（`scheduler.zig:126`）都会设置它。 | 每个运行有自己的停止标志；信号处理移到 CLI；Windows 补上 Ctrl-C。 |
| `src/visa/loader.zig` | `execute()` 和 `listResources()`（`src/root.zig`）每次调用都执行 `loader.load`；库句柄从不关闭（`loader.zig:79-81`）。 | operord 只加载一次，所有运行共用。 |
| `src/executor/pipeline/sinks.zig` `AsyncLog` | 采样线程把格式化好的文本（带 `[PLAN]`、`[task]`、`[WARN]`、`[SUMMARY]` 等终端颜色标签）或实时显示区的快照（`LogMessage.echo`）推进 SPSC 队列，日志线程再写到 `ExecOptions.log`。`session.LogSink` 只接收字节。 | 改成结构化事件，文本只是其中一种渲染结果。 |
| `src/diagnostic.zig` | 诊断已经是结构化的：`Diagnostic{severity, context, source_kind, source, span, message}`，通过 `Reporter` vtable 上报。但唯一的实现 `Diagnostics` 收到后立即渲染成文本，`recipe.precompilePathFromAdapterDir` 也只接受 writer。 | 增加一个把诊断转成事件的 `Reporter` 实现。 |
| `src/api/hub.zig`、`src/api/server.zig` | `Hub` 已经实现了按客户端独立缓冲的帧分发（默认 256 帧，满了就丢弃新到的帧），但只在 recipe 设置 `api_port` 时随 `ApiServer` 一起创建。`ApiServer` 绑定 `0.0.0.0`，没有鉴权，`execute()` 返回时关闭。 | 帧订阅变成流水线的公共接口，`ApiServer` 只是使用者之一。 |
| 仪器 | 运行开始时由 `execute()` 打开，结束时关闭；`src/repl.zig` 的 `ReplContext` 自己维护一组连接。`include/visa.h` 声明了 `viLock`/`viUnlock`，但 `loader.zig` 的 Vtable 没有绑定。 | 统一登记仪器占用，并加锁。 |
| recipe | 没有收尾步骤。取消或出错时，仪器停在当时的状态（比如电源输出还开着）。 | 增加 `teardown`。 |

## 3. 总体结构

```text
operor（CLI）─┐                          ┌─ GUI
              └─ Unix socket + JSON-RPC ─┘
                          │
                       operord
                       ├─ 连接线程：每个客户端一个
                       ├─ Runs
                       │   └─ Run：事件日志（带序号）、帧订阅、采样/流水线/日志/监控线程
                       ├─ InstrumentRegistry：仪器占用与锁
                       └─ VISA：整个进程只加载一次
```

采样线程只往无锁队列里推数据，从不直接写 socket。客户端处理慢，最多让它自己的缓冲区溢出，不会影响采样和其他客户端。

连接、推送和 accept 循环都是 `std.Io` 的任务：accept 循环由 `io.concurrent` 启动，每个连接放进一个 `std.Io.Group`，订阅的推送任务也由 `io.concurrent` 启动。关闭时取消这些任务即可，阻塞在 socket 读写上的任务会收到 `error.Canceled`。运行本身的线程仍是 `std.Thread`，按运行的停止标志在安全点停下（见 4.2）。

代码划分：

| 位置 | 内容 |
|---|---|
| `src/main.zig`、`src/cli/` | `operor` 可执行文件：现有命令，加上连接 operord 的客户端命令 |
| `src/operord/main.zig` | `operord` 可执行文件的入口：解析参数、处理信号、启动服务端 |
| `src/daemon/` | 服务端：`Server`（监听和关闭）、`Connection`（每个客户端一个任务）、`Runs`（运行表）、`EventLog`（每个运行的事件日志）、`RuntimeDir`（目录和锁）。放在 operor 库模块里，`zig build test` 能直接测到 |
| `src/protocol/` | 双方交换的全部数据：事件和诊断的类型、JSON-RPC 消息、方法和通知、socket 的位置，以及一个简单的客户端 `Client`。单独做成一个只依赖 std、serde 和 known-folders 的模块，`operor`、`operord` 和以后用 Zig 写的 GUI 共用；GUI 引用它不会把 VISA 和 translate-c 带进来 |

## 4. core 改造（第 1 步，已实现）

这一部分不涉及 operord。`operor run` 的输出和改造前逐字节相同，唯一的有意改动是帧缓冲已满时的 `[WARN]` 标签现在和其他警告一样带颜色；在终端上，实时显示区的重绘次数变少，最终画面不变。原有测试全部通过。

### 4.1 Run 句柄（`src/executor/Run.zig`）

```zig
pub fn init(gpa: Allocator, env: *Env, spec: RunSpec, sink: EventSink) !*Run;
pub fn start(run: *Run) !void;
pub fn cancel(run: *Run) void;
pub fn wait(run: *Run) !void;
pub fn status(run: *const Run) Status;
pub fn deinit(run: *Run) void;
pub fn subscribeFrames(run: *Run, buffer_size: usize) !*Subscription;
pub fn unsubscribeFrames(run: *Run, subscription: *Subscription) void;
```

- `init` 加载 VISA（dry-run 除外）、预编译 recipe、打开仪器、建好流水线。准备失败时，原因已经作为事件发给 sink，然后返回 `error.Diagnosed`。
- `start` 启动流水线、采样线程和监控线程。监控线程取代了原来 `execute()` 里的轮询循环；采样线程一结束就会唤醒它，运行结束时不再多等最长 250 毫秒。
- `cancel` 只做原子操作，任何线程和信号处理函数都能调用。
- `wait` 返回运行失败时的错误，被取消的运行正常返回。`deinit` 会先取消仍在进行的运行并等它结束。
- `Status`：`ready`、`running`、`stopping`、`finished`、`failed`、`cancelled`。
- `Env`（`src/executor/Env.zig`）放进程级的共享资源：`io`，以及第一次需要时才加载的 VISA 和资源管理器。仪器注册表留到第 4 步。
- `RunSpec` 是原来 `ExecOptions` 里描述"运行什么"的字段；`visa_lib` 移到了 `Env`。
- `execute()` 保留，是 `init → start → wait → deinit` 的包装，原有测试不用改。

### 4.2 按运行取消

- 停止标志放进每个运行的 `SamplerState`；帧缓冲溢出时设置的也是本运行的标志。
- Ctrl-C 处理放在 `src/interrupt.zig`：`watch(T, context, handler, options)` 在 Ctrl-C（可选再加 SIGTERM）时调用 `handler(context)`，`unwatch` 恢复原来的处理方式。`operor run` 用它调用当前运行的 `cancel()`，operord 用它请求关闭。
- Windows 通过 `SetConsoleCtrlHandler`（std 没有封装，自己声明）也做到了按 Ctrl-C 正常停止。这部分只在交叉编译时检查过，还没在 Windows 上实际运行。

### 4.3 事件（`src/protocol/event.zig`）

| 事件 | 内容 | `operor run` 打印的文本 |
|---|---|---|
| `plan` | 预计迭代次数（可能未知） | `[PLAN] Expected iterations: …` |
| `task` | 任务序号和名字 | `[task] <name>` |
| `dry_run` | 适配器名和渲染后的命令 | `[dry-run] psu.yaml -> VOLT 5,(@1,2)` |
| `live` | 当前任务和 echo 变量的值 | 终端底部的实时显示区 |
| `warning` | 缓冲区使用率过高、帧溢出、帧缓冲已满、事件丢失 | `[WARN] …`，有的附带 `[HINT] …` |
| `setup_error` | 打不开适配器目录、加载不了 VISA | `error: …` |
| `diagnostic` | recipe 或适配器的问题（见 4.4） | `error: '<file>' …` |
| `run_error` | 运行中的错误，目前只有文件 sink 写入失败 | `[ERROR] …` |
| `summary` | 缓冲区容量、最大和当前使用量、溢出次数 | `[SUMMARY] …` |
| `state` | 新状态；运行的最后一个事件总是终态 | 无 |

- 事件类型在第 2 步移到了 protocol 模块：operord 把它们原样序列化发给客户端，客户端（包括 `operor attach`）解析回同样的类型。`src/executor/event.zig` 只保留 `EventSink` 和把诊断转成事件的 `DiagnosticEvents`。
- 事件里的错误是错误名（字符串，如 `"FileNotFound"`），不是 `anyerror`，这样事件转成 JSON 再还原不会丢信息。加载不了 VISA 时，事件只带 `path` 和 `symbol`，由 `symbol` 是否为空区分"找不到库"和"缺少函数"。
- `EventSink` 的写法和 `std.mem.Allocator` 一样：`ptr` 指向实现，`vtable` 放它的函数。它的调用不会并发；事件只在调用期间有效，要保留就用 `Event.clone` 深拷贝。
- `TextRenderer`（`src/executor/TextRenderer.zig`）把事件渲染成原来的文本，并管理终端的实时显示区。operord 会有自己的 sink（5.4 的事件日志）。
- 运行中的事件经 `EventQueue` 交给事件线程。改造前的日志队列是单生产者队列，但采样线程、监控线程和 sink 线程都会往里写，是一个数据竞争。`EventQueue` 基于 `std.Io.Queue`（多生产者、多消费者）：生产者用不阻塞的 `put`，队列满时丢弃并计数；事件线程阻塞在 `get` 上，运行结束时关闭队列，不再轮询。
- `TextRenderer` 每处理一个事件就 flush 一次。改造前运行期间不 flush，输出要攒满 1 KB 的缓冲才会出现在终端上。

### 4.4 诊断

- `recipe.precompile` 接收一个 `Reporter`。`Run.precompile` 打开适配器目录并预编译，打不开目录时发 `setup_error` 事件，recipe 的问题经 `DiagnosticEvents` 发成 `diagnostic` 事件。`Run.init`、`operor run --preview` 和 operord 的 `recipe.preview` 都走这条路；原来接收 writer 的 `precompilePathFromAdapterDir` 已删除。
- 事件引用的是预编译期间的内存，需要保留的 sink 用 `Event.clone` 复制。
- 诊断的文本格式抽成了 `diagnostic.write`，原来的 `Diagnostics` 和渲染器共用。
- 诊断的数据类型（`Diagnostic`、`Message` 等）在第 2 步移到了 `src/protocol/diagnostic.zig`，`src/diagnostic.zig` 重新导出它们并保留 `Reporter` 和渲染。JSON 里是完整的结构：严重级别、任务和步骤序号、仪器/适配器/命令/参数/变量名、出错的源码片段、片段内的字节范围（`span`）、消息种类（`message.kind`）及其参数。客户端用和 `operor run` 相同的代码渲染。
- 还没有行号和列号：表达式等片段只记录了片段内的位置，预编译不知道片段在 YAML 文件里的行列。

### 4.5 帧订阅（`src/executor/pipeline/hub.zig`）

- `Hub` 从 `src/api/` 移进流水线，不再和 WebSocket 绑在一起。`Run.subscribeFrames` 返回一个 `Subscription`：独立的有界队列，可以用 `waitForFrame` 等待；运行结束、所有帧都送达后自动关闭。
- 只有设置了 `pipeline.api_port` 或 `RunSpec.frame_subscriptions` 的运行才创建 `Hub`，`operor run` 不会多开线程。
- `Subscription` 基于 `std.Io.Queue`：hub 推送时不阻塞，队列满时新到的帧被丢弃并计数（`droppedCount`），从不拖慢采样；订阅者用 `receive` 等待并一次取走所有已到的帧（可取消），运行结束、帧都取完后返回 `error.Closed`。`docs/api.md` 原来写的是丢弃最旧的帧，和代码不符，已经改正。Hub 内部的转发队列也换成了 `std.Io.Queue`，广播线程不再轮询。
- `ApiServer` 改为通过订阅取数据。accept 循环是一个 `io.concurrent` 任务，连接放进 `std.Io.Group`，停止时取消它们并等它们结束，不再需要连自己一次来唤醒 accept，也不再手动记录和回收连接线程。改造前连接线程是 detach 的，服务停止、`Hub` 释放后它们还可能访问已释放的内存；一次性的 CLI 停止后进程马上退出，所以看不出问题，但在 operord 里会出错。

### 4.6 内存

一个运行的所有分配都在 `deinit` 后释放。测试 "many runs in one process leave nothing behind" 在同一个进程里连续执行 20 个带 echo 和帧订阅的运行，由 `std.testing.allocator` 检查泄漏。

## 5. 通信协议

### 5.1 传输与目录

使用 Unix domain socket，只允许同一个用户连接。

| 平台 | `operord.sock`、`operord.lock` | `operord.log`（第 3 步） | 运行记录（第 3 步） |
|---|---|---|---|
| macOS | `~/Library/Application Support/operor/` | `~/Library/Logs/operor/` | `~/Library/Application Support/operor/runs/` |
| Linux | `$XDG_RUNTIME_DIR/operor/`，未设置时用 `/tmp/operor-<uid>/` | `${XDG_STATE_HOME:-~/.local/state}/operor/` | 同日志目录下的 `runs/` |
| Windows | `%LOCALAPPDATA%\operor\` | 同左 | 同左，`runs\` |

- 目录由 `protocol.paths.runtimeDir` 决定，平台目录用 known-folders 查（macOS、Linux 用它的 `runtime`，Windows 用 `local_configuration`，因为它在 Windows 上的 `runtime` 是 `%LOCALAPPDATA%\Temp`，可能被磁盘清理清空）。operord 和客户端用同一个函数，所以总能找到对方。
- 目录以 0700 创建；已经存在的目录也会改成 0700。只有属主能改权限，改不了就说明目录属于别人，operord 拒绝启动，这一步同时就是属主检查。Windows 的 `%LOCALAPPDATA%` 默认只有当前用户能访问。因此本机通信不需要 token。
- 环境变量 `OPEROR_RUNTIME_DIR` 可以覆盖目录，测试时指向临时目录。
- socket 路径有长度上限（macOS 103 字节，Linux 107 字节）。超出时报错，并提示用 `OPEROR_RUNTIME_DIR` 换一个短路径。

Windows 版继续支持 Windows 10。Windows 10 的常规版本已在 2025 年 10 月停止支持，但 LTSC 版本还在支持期内，在实验室和工控机上很常见。

Windows 从 Windows 10 1803 开始支持 AF_UNIX。Zig 0.17.1 的 std 按目标的最低版本决定是否启用它：最低版本不低于 `win10_rs4`（1803）才启用（`std.Io.net.has_unix_sockets`）。Zig 默认的 Windows 最低版本是 `win10`（1507），实测 `-Dtarget=x86_64-windows` 时 `has_unix_sockets` 为 false。

所以 `build.zig` 在目标是 Windows 且没有显式指定最低版本时，把最低版本提到 `win10_rs4`（已实现）。CI 里的 `-Dtarget`、发布产物的文件名和 `install.ps1` 里的目标名都不用改；`x86_64-windows`、`aarch64-windows` 都能编译。这样做会放弃 1803 之前的 Windows 10，但这些版本微软都已停止支持。仍在支持期内的 LTSC 2019（1809）和 LTSC 2021（21H2）都不受影响。

### 5.2 消息格式

JSON-RPC 2.0，每行一条 JSON，用 serde 编解码。单行上限 1 MiB，超出就断开连接。请求的 `id` 必须是整数。调试时可以用 `socat - UNIX-CONNECT:<socket 路径>` 手动发请求。

解码分两步：先读出 `jsonrpc`、`id`、`method` 和 `error`，判断是请求、通知还是响应，再按方法把整条消息解码成对应的类型。这样 `params` 不用先存成动态的 JSON 值。

请求和响应：

```json
→ {"jsonrpc":"2.0","id":1,"method":"run.start","params":{"adapter_dir":"/abs/adapters","recipe":"/abs/r1.yaml","dry_run":true}}
← {"jsonrpc":"2.0","id":1,"result":{"run":"20261118-153012-1"}}
```

订阅后由 operord 主动推送（JSON-RPC notification，没有 `id`）：

```json
← {"jsonrpc":"2.0","method":"run.event","params":{"run":"20261118-153012-1","seq":4,"event":{"type":"task","data":{"index":1,"name":"sweep"}}}}
← {"jsonrpc":"2.0","method":"run.frames","params":{"run":"20261118-153012-1","dropped":0,"frames":[{"fields":[{"name":"voltage","value":"1.230"}]}]}}
```

- 事件是 `{"type": <种类>, "data": <内容>}`。内容本身是 union 的（`warning`、`setup_error`、`run_error`，以及诊断的 `message`），用 `kind` 字段区分：`{"type":"warning","data":{"kind":"buffer_usage_high","percent":92}}`。
- 运行 ID 是运行开始时的 UTC 时间加一个递增的序号，如 `20261118-153012-1`。
- 帧的 JSON 结构沿用 `docs/api.md`。等有基准数据证明 JSON 是瓶颈，再考虑二进制编码。

### 5.3 方法

除 `hello` 外，所有方法都要求连接上先做过 `hello`。路径参数必须是绝对路径。

| 方法 | 参数 | 返回 | 说明 |
|---|---|---|---|
| `hello` | `protocol`、`client` | `protocol`、`version`、`pid` | 协议版本不同时返回 `protocol_mismatch` |
| `daemon.status` | — | `version`、`protocol`、`pid`、`started_at`、`active_runs`、`clients` | |
| `daemon.shutdown` | `cancel_runs`（默认 false） | `{}` | 有进行中的运行且 `cancel_runs` 为 false 时返回 `run_active`；响应发出后 operord 开始关闭 |
| `resources.list` | — | `resources` | VISA 资源地址；加载不了 VISA 时返回 `setup_failed` |
| `recipe.preview` | `adapter_dir`、`recipe` | `text`、`events` | 对应 `operor run --preview`；`events` 是预编译时的警告 |
| `run.start` | `adapter_dir`、`recipe`、`dry_run`（默认 false） | `run` | 准备失败时返回 `setup_failed`，原因在 `error.data.events` |
| `run.list` | — | `runs` | 每项是 `id`、`status`、`adapter_dir`、`recipe`、`dry_run`、`created_at`、`finished_at`、`err` |
| `run.get` | `run` | `run`、`columns`、`frame_count`、`latest_frame`、`summary` | `summary` 在运行结束后才有 |
| `run.cancel` | `run` | `{}` | 幂等 |
| `run.subscribe` | `run`、`from_seq`（默认 1）、`frames`（默认 false） | `seq` | 之后推送 `run.event`；`frames` 为 true 时还推送 `run.frames`。同一连接重复订阅返回 `already_subscribed` |
| `run.unsubscribe` | `run` | `{}` | 没订阅也不报错；连接断开时自动取消 |
| `run.remove` | `run` | `{}` | 只能删除已结束的运行，否则返回 `run_active` |

时间都是 Unix 毫秒。

错误码沿用 JSON-RPC 的 `-32700`、`-32600`、`-32601`、`-32602`、`-32603`，operord 自己的在 `-32000` 到 `-32099` 之间：

| 代码 | 名字 | 含义 |
|---|---|---|
| -32000 | `hello_required` | 第一条请求不是 `hello` |
| -32001 | `protocol_mismatch` | 协议版本不同 |
| -32002 | `run_not_found` | 没有这个运行 |
| -32003 | `run_active` | 运行还没结束，或者还有运行在进行 |
| -32004 | `setup_failed` | 准备运行或预编译失败，`error.data.events` 是 `operor run` 会打印的那些事件 |
| -32005 | `already_subscribed` | 这个连接已经订阅了这个运行 |

交互会话的 `session.*` 见第 7 节。

### 5.4 事件日志与重连

- 每个运行的事件从 1 开始按顺序编号，保存在 operord 内存里（`EventLog`）。追加写入 `runs/<id>/events.jsonl` 和结束时的 `runs/<id>/run.json` 留到第 3 步。
- `live` 事件只保留最新一条，不编号（推送时 `seq` 为 null），也不落盘。订阅者只收到它还没看到的最新值；运行结束后不再推送 `live`。
- 订阅时带上 `from_seq`：operord 先补发 `seq ≥ from_seq` 的事件（每批最多 256 条），再接着推送新事件，不重复、不遗漏。`run.subscribe` 的响应总是先于该订阅的第一条通知到达。
- 每个订阅有一个推送任务，它按自己的进度读事件日志，所以读得慢的客户端只是落后，不会丢事件，也不影响运行和其他客户端。
- 数据帧只推送实时数据，不回放。完整数据在文件 sink（`file_path`）里。客户端重连后先用 `run.get` 拿最新一帧作为快照。帧推送使用 4.5 的订阅，客户端读得太慢时丢帧，丢了多少在 `dropped` 里。
- 已结束的运行留在内存里，直到 `run.remove` 或 operord 退出。保留多少个、多久，以及 operord 重启后从 `runs/` 读回，见第 3 步和第 11 节。

### 5.5 路径

operord 的工作目录和客户端不同，客户端发送前把 recipe 路径和适配器目录转成绝对路径，operord 拒绝相对路径。`file_path` 本来就相对 recipe 所在目录解析（`Run.zig` 的 `resolveConfiguredPath`），recipe 路径是绝对路径时不受影响。因此 `operor submit` 打印的诊断里是 recipe 的绝对路径，而 `operor run` 打印的是命令行上给的路径。

## 6. operord 进程

### 6.1 启动与单实例

直接运行 `operord` 就是在前台运行，调试、测试和以后的系统服务都这样启动它。启动顺序：

1. 创建或检查目录（权限 0700，属主是当前用户，见 5.1）。
2. 打开 `operord.lock`，用 `std.Io.File.tryLock` 加排他锁。失败说明已经有 operord 在运行，报错退出。
3. 拿到锁后，删除可能残留的 `operord.sock`（锁保证没有别的 operord 在用它），然后开始监听。
4. 写 `operord.json`：pid、版本、协议版本、socket 路径、启动时间。（第 3 步，和 `operor daemon status` 一起做；现在还没有读它的程序。）
5. VISA 在第一次需要时才加载，加载失败只让对应的请求报错。没装 VISA 的机器上照样能跑 dry-run。

第 1 到 3 条和第 5 条已实现（`src/daemon/RuntimeDir.zig`、`src/operord/main.zig`）。operord 可以用 `--visa-lib` 指定 VISA 库，和 `operor run` 一样。

进程崩溃时操作系统会释放文件锁，所以不会因为锁文件残留而起不来。

### 6.2 自动启动

客户端（`operor submit`、`operor ps`、GUI 等）连不上 socket 时，在后台启动 `operord`，然后重试连接，间隔逐渐加长，最多等 2 秒左右。`operor daemon start` 做的是同一件事。

- 查找 `operord` 时，先看 `operor` 所在的目录（`std.process.executableDirPathAlloc`），找不到再从 `PATH` 里找。
- POSIX：用 `std.process.SpawnOptions` 的 `pgid = 0` 让 operord 进入新的进程组，终端里的 Ctrl-C 不会传给它；标准输入输出接到 `/dev/null`。operord 启动后调用 `std.c.setsid()`（operor 已经链接 libc）脱离终端，并忽略 SIGHUP。
- Windows：用 `create_no_window = true` 启动，operord 不附在启动它的终端上，关掉终端不影响它。这一点实现时要在 Windows 上实际验证。

### 6.3 空闲退出

没有进行中的运行、没有客户端连接、也没有交互会话，持续 `--idle-timeout`（默认 10 分钟）后自动退出。已结束运行的记录在 `runs/` 里，operord 退出后仍然能查到。`operord --idle-timeout 0` 表示不自动退出，作为系统服务运行时使用。

### 6.4 关闭

收到 SIGTERM、SIGINT 或 `daemon.shutdown` 时：

1. 停止接受新连接和新运行。
2. 处理进行中的运行：`daemon.shutdown` 默认拒绝，`cancel_runs` 为 true 时才取消；SIGTERM（系统关机或 `kill`）直接取消所有运行。
3. 等待运行执行完 teardown 并关闭仪器，最多等 30 秒。
4. 删除 socket 和 `operord.json`，释放锁，退出。

现在的实现（`Server.serve`）：信号处理函数和 `daemon.shutdown` 都只设置一个 `std.Io.Event`；`serve` 醒来后取消 accept 任务，取消连接所在的 `std.Io.Group`（连接的订阅推送随之停止），再请求所有运行停止，然后等它们停下、删除 socket、释放锁。teardown 和 30 秒上限属于第 3、4 步。

### 6.5 日志

operord 自己的日志写到 `operord.log`：启动和退出、客户端连接、运行开始和结束、内部错误。超过 10 MiB 时轮转，保留一个旧文件。运行本身的输出不写在这里，而是在各自的事件日志里。

### 6.6 构建与发布

- `build.zig` 增加第二个可执行文件 `operord`，入口是 `src/operord/main.zig`（已实现）。`zig build test` 也运行 protocol 模块和 operord 的测试。
- 发布包里同时放 `operor` 和 `operord`。CI 的 Package Artifact 步骤现在只复制 `operor`，`install.sh` 和 `install.ps1` 也只安装 `operor`，三处都要加上 `operord`（第 3 步）。
- 两个程序必须来自同一个版本，连接时由 `hello` 检查（见第 11 节）。

## 7. 仪器管理

- **InstrumentRegistry**：按资源地址登记每台仪器被谁占用。运行在 `init` 时一次申请它用到的全部仪器；有冲突时 `run.start` 失败，错误里写明是哪台仪器、被哪个运行或会话占用。以后可以改成排队等待。比较地址前要先规范化（VISA 资源名不区分大小写，还可能有别名），具体做法实现时再定。
- **会话开关时机**：第一版和现在一样，运行开始时打开仪器，结束时关闭，注册表只记录占用关系。如果以后发现某些仪器反复打开太慢，再改成由 operord 保持会话。
- **`viLock`**：在 loader 的 Vtable 里绑定 `viLock`/`viUnlock`，打开仪器后加 `VI_EXCLUSIVE_LOCK`，防止本机其他 VISA 程序（NI MAX、pyvisa 脚本等）同时操作这台仪器。拿不到锁时报错并说明原因。
- **teardown**：recipe 增加 `teardown` 步骤列表，比如关闭电源输出。运行正常结束、出错或被取消时都会执行，仪器没能打开的情况除外。teardown 本身出错只记录，不覆盖原来的错误；整体有超时。`operor run` 也能用上。
- **交互会话**：新增 `session.open`、`session.write`、`session.read`、`session.query`、`session.close`。会话和运行一样要先占用仪器，并且归属于打开它的连接；连接断开后会话自动关闭，GUI 崩溃不会让仪器一直被占着。
- **REPL**：`operor repl` 在 operord 运行时通过它打开会话，这样不会和正在执行的 recipe 抢仪器；operord 没在运行时保持现在的进程内方式。

## 8. 客户端

### 8.1 operor 命令行

| 命令 | 说明 |
|---|---|
| `operor run …` | 不变，在自己的进程里执行，不经过 operord |
| `operor submit -d <dir> <recipe> [--dry-run] [--attach]` | 交给 operord 执行，打印运行 ID 后返回；`--attach` 表示提交后直接 attach |
| `operor ps` | 列出运行及其状态 |
| `operor attach <id>` | 显示运行的输出，格式和 `operor run` 相同；运行结束时以运行的结果作为退出码 |
| `operor stop <id>` | 取消运行 |
| `operor daemon start\|stop\|status` | 在后台启动 operord、关闭它、查看它的状态（第 3 步） |

- `submit`、`ps`、`attach`、`stop` 已实现（`src/cli/`），通过 `protocol.Client` 连接；operord 没在运行时提示先启动它。
- 在 `attach` 里按 Ctrl-C 只会断开，不会停止运行。误按一下 Ctrl-C 不应该停掉跑了一整晚的测量，要停止就显式执行 `operor stop`。
- `attach` 从第一个事件开始显示，用的是 `operor run` 的 `TextRenderer`，所以输出和 `operor run` 逐字节相同（缓冲区占用等随时序变化的数字除外）。运行失败时以 1 退出，并在 stderr 写出错误名。
- `submit --attach` 把运行 ID 写到 stderr，stdout 和 `operor run` 一样。
- `ps` 和 `attach` 支持 `--json`：`ps --json` 每行一个运行，`attach --json` 每行一个 `run.event` 的参数。

`operord` 本身只有少量选项：`--visa-lib <path>`，以后加 `--idle-timeout <秒>`。目录用 `OPEROR_RUNTIME_DIR` 覆盖。

### 8.2 `api_port` 服务

继续保留，用浏览器看数据很方便，但改为通过 4.5 的订阅接口取数据。默认绑定地址改成 `127.0.0.1`，另加一个 `api_host` 字段，需要从别的机器访问时显式设成 `0.0.0.0`。这是行为变更，实现时要同步更新 `docs/api.md` 和 README。

### 8.3 GUI

GUI 只通过协议和 operord 通信，不链接 operor 的执行代码，所以 dvui 和 Native SDK 都可以用：

- dvui：用 Zig 写，可以直接使用 `src/protocol/` 模块。dvui 的 main 分支要求 Zig 0.17.0，和 operor 一致。
- Native SDK：它固定使用 Zig 0.16.0，但 GUI 不编译 operor，所以版本不一致没有影响。可以在 TypeScript service（子进程）里直接连 socket，也可以用 `fx.spawn` 运行 `operor attach --json` 逐行读事件（每行上限 4 KiB）。

选哪个单独决定，不影响前四步。

## 9. 测试

dry-run 不接触硬件，下面的测试都能在现在的 CI（Ubuntu）上跑：

- **Run 句柄**：dry-run recipe 的启动、等待和取消；两个运行同时进行，取消其中一个不影响另一个；事件顺序正确。
- **CLI 输出**：现有测试检查的文本保持不变。
- **协议**（已实现，`src/daemon/Server.zig`）：在测试里启动服务端，目录指向临时目录，通过真实的 socket 和 `protocol.Client` 调用各个方法：一个客户端收到 dry-run 的全部事件，另一个客户端用 `from_seq` 续订，事件没有缺口也没有重复；`hello` 之前的请求、协议版本不同、相对路径、recipe 有错、运行中删除或关闭、取消运行；关闭时有订阅和帧推送正在进行。另有事件日志、运行 ID、协议消息的单元测试。
- **生命周期**：第二个 operord 实例报错退出、有残留 socket 文件时能正常启动（已实现，`RuntimeDir.zig`）；`--idle-timeout` 设得很短时会自动退出；重启后还能从 `runs/` 读到已结束的运行（第 3 步）。
- **内存**：连续启动、结束几十个运行，用 `std.testing.allocator` 检查泄漏。
- **Windows**：CI 现在只在 Ubuntu 上跑测试，Windows 只做交叉编译。socket 相关的代码至少要在 Windows 上实际跑一遍，或者给 CI 加一个 Windows 测试任务。

## 10. 实施顺序

每一步单独合并，合并时测试全部通过：

1. **core 改造**（第 4 节，已完成）：Run 句柄、按运行取消（包括 Windows Ctrl-C）、事件接口和文本渲染、诊断 Reporter、帧订阅接口、按运行分配内存。不引入 operord，CLI 输出不变。
2. **前台运行的 operord 和协议**（第 5 节、6.1、8.1，已完成）：新增 `operord` 可执行文件、`src/protocol/` 和 `src/daemon/`；实现 `hello`、`daemon.status`、`daemon.shutdown`、`run.*`、`resources.list`、`recipe.preview`；`operor` 增加 `submit`、`ps`、`attach`、`stop`；单实例锁；配 dry-run 集成测试。Windows 最低版本也在这一步提到了 1803。
3. **生命周期**（6.2 到 6.6）：自动启动、空闲退出、运行记录落盘、`operord.json`、operord 日志、`operor daemon start|stop|status`、发布包和安装脚本加入 operord。
4. **仪器**（第 7 节）：注册表、`viLock`、teardown、交互会话，REPL 改用 operord。
5. **GUI**（8.3）。
6. **以后按需要再做**：系统服务（launchd、systemd、Windows 服务）、运行队列、远程访问（TLS 加 token）、每个运行一个子进程。

README 的 Requirements 还要写明 Windows 最低版本是 Windows 10 1803（5.1）。

## 11. 风险与待定事项

- **单进程风险**：所有运行都在 operord 这一个进程里，VISA 驱动崩溃或 operor 自身的 bug 会让所有运行一起中断。缓解办法是以后让 operord 为每个运行启动一个 worker 子进程，operord 只负责管理和转发，协议不用改。
- **版本不一致**：`operor` 和 `operord` 一起发布、一起安装，但升级后旧的 operord 进程可能还在运行。`hello` 发现主版本不同时，客户端提示用户执行 `operor daemon stop`；没有进行中的运行时可以自动重启 operord。
- **系统睡眠**：README 提醒实验期间要防止电脑睡眠。operord 可以在有运行进行时主动阻止系统睡眠（macOS 用 IOPMAssertion，Windows 用 `SetThreadExecutionState`）。
- **事件日志在内存里**：第 3 步落盘之前，已结束的运行要等 `run.remove` 或 operord 退出才释放。dry-run 每发一条命令记一个事件，长时间的 dry-run 会让日志一直变大。
- **Windows**：operord、socket 和 Ctrl-C 处理在 Windows 上只交叉编译过，没有实际运行过。

已知问题：Zig 0.17.1 的 `std.debug.captureCurrentStackTrace` 会用可取消的锁锁住 std.debug 的模块表。分配器在 Debug 构建下默认记录调用栈，锁有争用时，它会拿走正在分配内存的任务尚未处理的取消请求，并丢掉 `error.Canceled`；那个任务就再也不知道自己被取消了。实际表现是测试里 operord 关闭时偶尔卡住：连接任务停在 socket 读上，`Group.cancel` 一直等它。为此 `operor` 和 `operord` 都通过 `src/process_init.zig` 启动：内容和 `std.process.Init` 相同，只是分配器不记录调用栈（Debug 构建仍然检查泄漏）。测试里的服务端也这样配置。等 std.debug 在这里屏蔽取消（它的其他函数已经用 `swapCancelProtection(.blocked)` 这样做）后去掉这层。

待定：

- `api_port` 默认绑定地址改成 `127.0.0.1`，会影响现在从别的机器访问的用户。
- REPL 默认走 operord 还是进程内。
- `runs/` 里保留多少个运行、保留多久。
- 仪器会话每次运行都开关，还是由 operord 保持。
- operord 是否负责阻止系统睡眠。
