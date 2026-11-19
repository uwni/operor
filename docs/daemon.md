# operord 设计

状态：第 1 步（core 改造）、第 2 步（前台运行的 operord 和协议）和第 3 步（生命周期）已实现（2026-11-19）；第 4 步起尚未实现。第 2 节描述的是改造前的代码，行号对应当时的版本。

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

这一版不做：跨机器远程访问、运行队列、系统级服务（开机启动、不依赖用户登录）、每个运行一个子进程。按需启动用的是用户自己的服务管理器（6.2）。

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
| `src/daemon/` | 服务端：`Server`（监听、空闲退出和关闭）、`Connection`（每个客户端一个任务）、`Runs`（运行表和磁盘上的运行记录）、`EventLog`（每个运行的事件日志）、`Activity`（客户端和运行的计数）、`RuntimeDir`（目录、锁和 socket 文件）、`activation`（从服务管理器接过监听 socket）、`LogFile`（operord 的日志）。放在 operor 库模块里，`zig build test` 能直接测到 |
| `src/protocol/` | 双方交换的全部数据：事件和诊断的类型、JSON-RPC 消息、方法和通知、各个目录的位置，以及一个简单的客户端 `Client`。单独做成一个只依赖 std、serde 和 known-folders 的模块，`operor`、`operord` 和以后用 Zig 写的 GUI 共用；GUI 引用它不会把 VISA 和 translate-c 带进来 |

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
| `plan` | 预计迭代次数（可能未知）；运行准备好之后才发 | `[PLAN] Expected iterations: …` |
| `task` | 任务序号和名字 | `[task] <name>` |
| `dry_run` | 适配器名和渲染后的命令 | `[dry-run] psu.yaml -> VOLT 5,(@1,2)` |
| `live` | 当前任务和 echo 变量的值 | 终端底部的实时显示区 |
| `warning` | 缓冲区使用率过高、帧溢出、帧缓冲已满、事件丢失 | `[WARN] …`，有的附带 `[HINT] …` |
| `setup_error` | 打不开适配器目录、加载不了 VISA、打不开仪器、仪器被别的运行或会话占用 | `error: …` |
| `diagnostic` | recipe 或适配器的问题（见 4.4） | `error: '<file>' …` |
| `run_error` | 运行中的错误：文件 sink 写入失败、teardown 的步骤出错或超时 | `[ERROR] …` |
| `summary` | 缓冲区容量、最大和当前使用量、溢出次数 | `[SUMMARY] …` |
| `teardown` | recipe 的 teardown 开始执行（第 7 节） | `[teardown]` |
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

| 平台 | `operord.sock`、`operord.lock` | `operord.log` | 运行记录 |
|---|---|---|---|
| macOS | `~/Library/Application Support/operor/` | `~/Library/Logs/operor/` | `~/Library/Application Support/operor/runs/` |
| Linux | `$XDG_RUNTIME_DIR/operor/`，未设置时用 `/tmp/operor-<uid>/` | `${XDG_STATE_HOME:-~/.local/state}/operor/` | 同日志目录下的 `runs/` |
| Windows | `%LOCALAPPDATA%\operor\` | 同左 | 同左，`runs\` |

- 目录由 `protocol.paths.runtimeDir` 决定，平台目录用 known-folders 查（macOS、Linux 用它的 `runtime`，Windows 用 `local_configuration`，因为它在 Windows 上的 `runtime` 是 `%LOCALAPPDATA%\Temp`，可能被磁盘清理清空）。operord 和客户端用同一个函数，所以总能找到对方。
- 目录以 0700 创建；已经存在的目录也会改成 0700。只有属主能改权限，改不了就说明目录属于别人，operord 拒绝启动，这一步同时就是属主检查。Windows 的 `%LOCALAPPDATA%` 默认只有当前用户能访问。因此本机通信不需要 token。
- 环境变量 `OPEROR_RUNTIME_DIR` 可以覆盖 socket 和锁的目录，`OPEROR_STATE_DIR` 可以覆盖日志和运行记录的目录（日志在它里面，运行记录在它的 `runs/` 里），测试时都指向临时目录。日志和运行记录的平台目录同样用 known-folders 查：它的 `logs` 在 macOS 上是 `~/Library/Logs`，在 Linux 上是 `$XDG_STATE_HOME`；运行记录在 macOS 上放在 `data`（`~/Library/Application Support`），Windows 上两者都用 `local_configuration`（known-folders 在 Windows 上的 `logs` 也是 `Temp`）。这些函数都在 `protocol.paths` 里。
- 这两个环境变量都必须是绝对路径，相对路径直接报错（和 XDG 对 `XDG_*` 变量的要求一样）：operord 和客户端的工作目录不同，由服务管理器启动时更是如此，相对路径对两边的含义不一样。
- socket 路径有长度上限（macOS 103 字节，Linux 107 字节）。超出时报错，并提示用 `OPEROR_RUNTIME_DIR` 换一个短路径。

Windows 版继续支持 Windows 10。Windows 10 的常规版本已在 2025 年 10 月停止支持，但 LTSC 版本还在支持期内，在实验室和工控机上很常见。

Windows 从 Windows 10 1803 开始支持 AF_UNIX。Zig 0.17.1 的 std 按目标的最低版本决定是否启用它：最低版本不低于 `win10_rs4`（1803）才启用（`std.Io.net.has_unix_sockets`）。Zig 默认的 Windows 最低版本是 `win10`（1507），实测 `-Dtarget=x86_64-windows` 时 `has_unix_sockets` 为 false。

所以 `build.zig` 在目标是 Windows 且没有显式指定最低版本时，把最低版本提到 `win10_rs4`（已实现）。CI 里的 `-Dtarget`、发布产物的文件名和 `install.ps1` 里的目标名都不用改；`x86_64-windows`、`aarch64-windows` 都能编译。这样做会放弃 1803 之前的 Windows 10，但这些版本微软都已停止支持。仍在支持期内的 LTSC 2019（1809）和 LTSC 2021（21H2）都不受影响。

### 5.2 消息格式

JSON-RPC 2.0，每行一条 JSON，用 serde 编解码。单行上限 1 MiB，超出就断开连接；operord 自己的结果超过上限时不发出去，改为回复 `internal_error`。请求的 `id` 必须是整数。调试时可以用 `socat - UNIX-CONNECT:<socket 路径>` 手动发请求。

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

除 `hello`、`daemon.status` 和 `daemon.shutdown` 外，所有方法都要求连接上先做过成功的 `hello`。后两者不论双方的协议版本是否相同都能用，所以客户端总能看到正在运行的是哪个 operord，并把它关掉（比如升级之后）；它们的参数和返回以后只能增加带默认值的字段。路径参数必须是绝对路径。

| 方法 | 参数 | 返回 | 说明 |
|---|---|---|---|
| `hello` | `protocol`、`client` | `protocol`、`version`、`pid` | 协议版本不同时返回 `protocol_mismatch` |
| `daemon.status` | — | `version`、`protocol`、`pid`、`started_at`、`active_runs`、`clients`、`log_file` | 不要求 `hello` |
| `daemon.shutdown` | `cancel_runs`（默认 false） | `{}` | 不要求 `hello`。有进行中的运行且 `cancel_runs` 为 false 时返回 `run_active`；响应发出后 operord 开始关闭 |
| `resources.list` | — | `resources` | VISA 资源地址；加载不了 VISA 时返回 `setup_failed` |
| `recipe.preview` | `adapter_dir`、`recipe` | `text`、`events` | 对应 `operor run --preview`；`events` 是预编译时的警告 |
| `run.start` | `adapter_dir`、`recipe`、`dry_run`（默认 false） | `run` | 准备失败时返回 `setup_failed`，原因在 `error.data.events` |
| `run.list` | — | `runs` | 每项是 `id`、`status`、`adapter_dir`、`recipe`、`dry_run`、`created_at`、`finished_at`、`err` |
| `run.get` | `run` | `run`、`columns`、`frame_count`、`latest_frame`、`summary` | `summary` 在运行结束后才有 |
| `run.cancel` | `run` | `{}` | 幂等 |
| `run.subscribe` | `run`、`from_seq`（默认 1）、`frames`（默认 false） | `seq` | 之后推送 `run.event`；`frames` 为 true 时还推送 `run.frames`。同一连接重复订阅返回 `already_subscribed` |
| `run.unsubscribe` | `run` | `{}` | 没订阅也不报错；连接断开时自动取消 |
| `run.remove` | `run` | `{}` | 只能删除已结束的运行，否则返回 `run_active`；同时删除它在磁盘上的记录 |
| `session.open` | `resource` | `session` | 打开交互会话（第 7 节）：先占用仪器，再加 VISA 独占锁。仪器被运行或别的会话占用时返回 `instrument_in_use`，打不开（包括被别的程序锁住）时返回 `instrument_error`，加载不了 VISA 时返回 `setup_failed`。会话属于这个连接，连接断开时自动关闭 |
| `session.close` | `session` | `{}` | 关闭会话，归还仪器 |
| `session.set` | `session`、`settings` | `{}` | 只改 `settings` 里给出的：`timeout_ms`、`read_termination`、`write_termination`、`query_delay_ms`、`chunk_size`；终止符最多 4 字节 |
| `session.write` | `session`、`data` | `{}` | 发送 `data`，后面跟上写终止符 |
| `session.read` | `session` | `data` | 读一个响应，去掉读终止符 |
| `session.query` | `session`、`data` | `data` | 写、等 `query_delay_ms`、再读 |

时间都是 Unix 毫秒。会话收发的 `data` 是 `{"text": "*IDN?"}` 或 `{"base64": "IzE0AP+AAQ=="}`：JSON 字符串只能装文本，不是合法 UTF-8 的字节（比如波形的二进制块）用 base64。operord 返回的数据能当文本时总是用 `text`。

错误码沿用 JSON-RPC 的 `-32700`、`-32600`、`-32601`、`-32602`、`-32603`，operord 自己的在 `-32000` 到 `-32099` 之间：

| 代码 | 名字 | 含义 |
|---|---|---|
| -32000 | `hello_required` | 第一条请求不是 `hello` |
| -32001 | `protocol_mismatch` | 协议版本不同 |
| -32002 | `run_not_found` | 没有这个运行 |
| -32003 | `run_active` | 运行还没结束，或者还有运行在进行 |
| -32004 | `setup_failed` | 准备运行或预编译失败，`error.data.events` 是 `operor run` 会打印的那些事件 |
| -32005 | `already_subscribed` | 这个连接已经订阅了这个运行 |
| -32006 | `session_not_found` | 这个连接上没有这个会话 |
| -32007 | `instrument_in_use` | 仪器被运行或别的会话占用，消息里写明是谁 |
| -32008 | `instrument_error` | VISA 打不开仪器（包括被别的程序锁住），或者读写失败、超时；消息里写明原因 |

### 5.4 事件日志与重连

- 每个运行的事件从 1 开始按顺序编号（`EventLog`）。运行准备好、拿到 ID 和目录之后，事件逐条追加到 `runs/<id>/events.jsonl`，每行就是承载它的 `run.event` 通知的参数，和 `operor attach --json` 打印的完全一样。准备阶段的事件（预编译的警告、`plan`）先留在内存里，拿到目录时一起写入。订阅者从文件读回事件，所以长时间的运行（比如每条命令一个事件的 dry-run）不会占满 operord 的内存。
- `live` 事件只保留最新一条，不编号（推送时 `seq` 为 null），也不落盘。订阅者只收到它还没看到的最新值；运行结束后不再推送 `live`。
- 订阅时带上 `from_seq`：operord 先补发 `seq ≥ from_seq` 的事件（每批最多 256 条），再接着推送新事件，不重复、不遗漏。`run.subscribe` 的响应总是先于该订阅的第一条通知到达。
- 每个订阅有一个推送任务，它用自己的文件句柄、按自己的进度读事件日志，只读到已经完整写入的行为止，所以读得慢的客户端只是落后，不会丢事件，也不影响运行和其他客户端。文件里的行原样拼进通知（`rpc.notificationStart`），不再解析和重新编码。
- 数据帧只推送实时数据，不回放。完整数据在文件 sink（`file_path`）里。客户端重连后先用 `run.get` 拿最新一帧作为快照。帧推送使用 4.5 的订阅，客户端读得太慢时丢帧，丢了多少在 `dropped` 里。
- `runs/<id>/run.json` 就是 `run.get` 的返回值：运行开始时写一次，结束时再写一次，每次整份替换（`createFileAtomic`），不会留下写了一半的文件。
- 运行记录一直保留，直到客户端用 `run.remove`（`operor rm`）删除；operord 退出后也还在。operord 启动时读回 `runs/` 里的全部记录，`ps`、`attach`、`run.get` 都能看到。测量数据（`file_path`）不属于运行记录，operord 从不删除。
- `run.json` 里的状态还没结束，说明上一个 operord 在运行途中停掉了（崩溃、被 kill、断电，或关闭时 30 秒内没停下）。这样的运行读回时记为 `failed`，错误名 `OperordExited`，结束时间取事件日志最后一次写入的时间；事件日志里写了一半的最后一行被截掉，末尾补上这个终态，所以 attach 照样能正常结束。
- 运行 ID 的序号每个 operord 从 1 开始，和已有记录重名时跳过（创建目录失败即重名）。

### 5.5 路径

operord 的工作目录和客户端不同，客户端发送前把 recipe 路径和适配器目录转成绝对路径，operord 拒绝相对路径。`file_path` 本来就相对 recipe 所在目录解析（`Run.zig` 的 `resolveConfiguredPath`），recipe 路径是绝对路径时不受影响。因此 `operor submit` 打印的诊断里是 recipe 的绝对路径，而 `operor run` 打印的是命令行上给的路径。

## 6. operord 进程

### 6.1 启动与单实例

operord 从不自己转入后台：不 fork、不 setsid，也不改工作目录。它就是一个普通的前台程序，"在后台常驻"由启动它的一方负责：服务管理器（6.2）、Windows 上的 operor，或者调试时在终端里直接运行它。这是 systemd 的 daemon(7) 对新式 daemon 的要求，launchd 也一样。启动顺序：

1. 看服务管理器有没有把监听 socket 交给它（`src/daemon/activation.zig`）。systemd 按 sd_listen_fds(3) 的约定：`LISTEN_PID` 等于自己的进程 ID 时，从文件描述符 3 开始接过 `LISTEN_FDS` 个 socket。launchd 通过 `launch_activate_socket("Listeners")` 交出它在 job 里定义的 socket。operord 只监听一个 socket，数量不对就报错退出。接过来的描述符改成阻塞模式，并设置 close-on-exec。
2. 创建或检查目录（权限 0700，属主是当前用户，见 5.1）。
3. 要自己监听时，先连一下 socket：能连上说明已经有人在监听（另一个 operord，或者服务管理器），报错退出，不去动它。这一步在拿锁之前做，因为连服务管理器的 socket 会让它拉起一个 operord，那个 operord 要拿锁。
4. 打开 `operord.lock`，用 `std.Io.File.tryLock` 加排他锁。失败说明已经有 operord 在运行，报错退出。
5. 要自己监听时，删掉没人监听的残留 `operord.sock` 再 bind，退出时删除它。socket 属于服务管理器时这两件事都不做：operord 退出后，服务管理器继续在上面监听。
6. 打开日志文件（6.5），读回 `runs/` 里的运行记录（5.4）。日志在拿到锁之后才打开，所以只有一个 operord 写它。
7. VISA 在第一次需要时才加载，加载失败只让对应的请求报错。没装 VISA 的机器上照样能跑 dry-run。

以上都已实现（`src/daemon/activation.zig`、`src/daemon/RuntimeDir.zig`、`src/operord/main.zig`）。operord 可以用 `--visa-lib` 指定 VISA 库，和 `operor run` 一样。

原计划还要写 `operord.json`（pid、版本、协议版本、socket 路径、启动时间），供 `operor daemon status` 读取。没有做：`daemon.status` 不要求 `hello`，任何版本的客户端都能直接问到这些信息，这个文件就没有读者了。

进程崩溃时操作系统会释放文件锁，所以不会因为锁文件残留而起不来。

### 6.2 按需启动

operord 由平台的服务管理器在第一个客户端连接时启动（socket activation），客户端只管连接：

- Linux：systemd 用户实例里的 `operord.socket` 和 `operord.service`（`~/.config/systemd/user/`）。socket 单元监听 `$XDG_RUNTIME_DIR/operor/operord.sock`（`SocketMode=0600`、`DirectoryMode=0700`），有连接进来时启动 service 单元里的 operord，并把 socket 交给它。
- macOS：launchd 的 launch agent（`~/Library/LaunchAgents/io.github.uwni.operord.plist`），在 `Sockets` 里定义同一个 socket（权限 0600）。

后台运行的一切由服务管理器负责：operord 没有终端，标准输出接到 journal（systemd）或丢弃（launchd），在服务管理器给的 cgroup 和工作目录里运行；用户注销时它被停止，`stop` 时收到 SIGTERM。operord 空闲退出（6.3）后，服务管理器继续监听，下一个连接再拉起一个。所以不需要传统的双重 fork：那是没有服务管理器的 SysV 时代，程序只能自己把自己变成后台进程的做法。在 systemd 下这样做反而会让 systemd 失去对进程的管理，而且也逃不出登录会话的 cgroup。

`operor daemon install` 写好这些文件，再让服务管理器加载（`systemctl --user enable --now operord.socket`，或 `launchctl bootstrap gui/<uid>`），最后连接一次，确认服务管理器确实会拉起 operord，并显示它的 pid。launchd 在 `launchctl` 返回之后才建好 socket，所以这次连接可能要稍等一下，和 Windows 上等 operord 启动用的是同一段代码。`operor daemon uninstall` 停掉并删除它们（`src/cli/service.zig`）。安装脚本装好二进制文件后会运行 `daemon install`。

- 单元和 property list 里都写绝对路径。operord 就是 operor 所在目录下的那个；socket 路径由 `protocol.paths` 算出，和客户端连接的完全一致。安装时设置了的 `OPEROR_RUNTIME_DIR`、`OPEROR_STATE_DIR` 会写进 service 的环境，让 operord 和客户端用同一组目录。
- 安装前如果有 operord 在运行，先请它关闭，再卸掉旧的定义，这样服务管理器才能接管 socket；它有进行中的运行时拒绝安装。
- Linux 上需要 `XDG_RUNTIME_DIR`，也就是要在登录会话里安装。

客户端连不上 socket 时：

- Linux、macOS：说明服务管理器没在为 operord 监听。客户端不会自己启动它，而是提示运行 `operor daemon install`，或者在终端里直接运行 `operord`。没有 systemd 的 Linux 只能用后者，或者把它写进自己的 init 系统的服务定义。
- Windows：AF_UNIX 没有按需激活的机制，所以由 operor 自己启动 operord（`daemon_client.launch`）。它不开控制台窗口，收不到这个终端里的 Ctrl-C；工作目录设为安装目录，不占用客户端的工作目录；带上和服务管理器启动时一样的空闲超时。然后每隔 5 到 200 毫秒重试连接，最多等 2 秒。Windows 没有僵尸进程和控制终端的问题。这一点还没在 Windows 上实际验证。

`operor daemon start` 在 Linux、macOS 上只是连接一次，服务管理器随之启动 operord；在 Windows 上和上面一样启动它。连上之后 `hello` 返回 `protocol_mismatch` 时，客户端用 `daemon.status` 问出对方的版本，提示先 `operor daemon stop`。

### 6.3 空闲退出

没有进行中的运行、没有客户端连接、也没有交互会话，持续 `--idle-timeout` 后自动退出；这期间有任何变化，计时都从头开始。默认值取决于谁启动了它：服务管理器启动的（以及 Windows 上 operor 启动的）默认 10 分钟，因为下一个客户端会让它再被启动；在终端里直接运行的默认不退出。`--idle-timeout 0` 表示不自动退出。已结束运行的记录在 `runs/` 里，operord 退出后仍然能查到。

已实现（交互会话属于第 4 步）：`Activity`（`src/daemon/Activity.zig`）在一个锁下记录客户端数和未结束的运行数，变化时广播；`Server` 里有一个等待任务，用 `std.Io.Condition.waitTimeout` 等到空闲满时长后请求关闭，没有轮询。

### 6.4 关闭

收到 SIGTERM、SIGINT、SIGHUP 或 `daemon.shutdown` 时：

1. 停止接受新连接和新运行。
2. 处理进行中的运行：`daemon.shutdown` 默认拒绝，`cancel_runs` 为 true 时才取消；SIGTERM（服务管理器停止它、系统关机或 `kill`）和 SIGHUP（运行它的终端关了）直接取消所有运行。
3. 等待运行执行完 teardown 并关闭仪器，最多等 30 秒。
4. 删除自己创建的 socket（属于服务管理器的不动），释放锁，退出。

现在的实现（`Server.serve`）：信号处理函数、`daemon.shutdown` 和空闲计时都只设置一个 `std.Io.Event`；`serve` 醒来后取消空闲计时和 accept 任务，取消连接所在的 `std.Io.Group`（连接的订阅推送随之停止），再请求所有运行停止，最多等 30 秒（`Activity.waitForRuns`）。每个运行有一个等待任务，运行停下后写好 `run.json` 才算结束。都停下了就删除自己创建的 socket、释放锁、正常退出；30 秒内没停下的，记一条错误后直接以 1 退出，这些运行在下次启动时记为 `OperordExited`（5.4）。teardown 属于第 4 步。

`operor daemon stop` 发出 `daemon.shutdown` 后，一直等到 operord 释放锁才返回：它用阻塞的 `File.lock` 等锁，和 35 秒的 `sleep` 一起放进 `std.Io.Select`，谁先完成就用谁，没有轮询。所以 `operor daemon stop && operor daemon start` 不会撞上还没退出的旧进程。operord 由服务管理器启动时，`daemon stop` 会说明下一个客户端连接时它会再被启动。

### 6.5 日志

operord 自己的日志写到 `operord.log`：启动和退出、客户端连接和断开（带 `hello` 里的客户端名）、运行开始、结束和删除、空闲退出、内部错误。超过 10 MiB 时改名为 `operord.log.1`（替换上一个），再开一个新文件。运行本身的输出不写在这里，而是在各自的事件日志里。

已实现（`src/daemon/LogFile.zig`）：operord 通过 `std_options.logFn` 把 `std.log` 接到日志文件，daemon 的代码直接用 `std.log`。每行以 UTC 时间开头，例如 `2026-11-19T10:15:30.123Z info: run 20261119-101530-1 finished`。写日志时屏蔽取消，和 `std.log.defaultLog` 一样。每行同时写到 stderr：在终端里直接运行时能看到，systemd 启动时进 journal，launchd 启动时丢弃。

### 6.6 构建与发布

- `build.zig` 增加第二个可执行文件 `operord`，入口是 `src/operord/main.zig`（已实现）。`zig build test` 也运行 protocol 模块和 operord 的测试。
- 发布包里同时放 `operor` 和 `operord`（CI 的 Package Artifact 步骤），`install.sh` 和 `install.ps1` 两个都安装；没有 `operord` 的旧版本照样能装。
- `install.sh` 先把新文件复制到同一目录下的临时文件，再改名替换，正在运行的 operord 继续用它启动时的文件。然后运行 `operor daemon install`（6.2），它会停掉没有进行中运行的旧 operord；注册失败（比如没有 systemd）只给出提示，不让安装失败。Windows 不能替换正在运行的 exe，`install.ps1` 复制失败时提示先停掉它再装。
- 两个程序必须来自同一个版本。协议版本不同时 `hello` 失败，客户端提示先 `operor daemon stop`；只是版本号不同时照常工作，`operor daemon status` 会同时列出两边的版本（见第 11 节）。

## 7. 仪器管理

以下都已实现（第 4 步）。

- **InstrumentRegistry**（`src/executor/InstrumentRegistry.zig`）：按资源地址登记每台仪器被谁占用。它在 `Env` 里，同一进程的运行和交互会话共用。运行在 `init` 时一次申请它用到的全部仪器，要么全部占到，要么一台也不占；有冲突时 `run.start` 失败，`setup_error.instrument_in_use` 写明是哪台仪器、被哪个运行（`run 20261119-092230-1`）或会话（`session 3 (operor 0.5.0)`）占用。为了在冲突信息里写出运行 ID，operord 在准备运行之前先预留 ID 和目录，准备失败时再删掉。比较之前先规范化地址：用 `viParseRsrcEx` 展开别名、补全省略的部分，再转成大写；VISA 解析不了的地址直接转大写。以后可以改成排队等待。
- **会话开关时机**：和以前一样，运行开始时打开仪器，结束时关闭；关闭在 teardown 之后、报告最终状态之前，所以客户端看到运行结束时，仪器已经可以给下一个运行用了。
- **VISA 独占锁**：`viOpen` 直接带 `VI_EXCLUSIVE_LOCK` 和 `VI_TMO_IMMEDIATE`，拿不到锁立即失败（`error.InstrumentLocked`），锁随 `viClose` 释放，所以不需要另外绑定 `viLock`/`viUnlock`。本机其他 VISA 程序（NI MAX、pyvisa 脚本、另一个终端里的 `operor run`）这时都不能操作这台仪器，报错是 "another program or VISA session is using it"。VISA 实现不支持给某类资源加锁（`VI_ERROR_NSUP_OPER`）时退回不加锁打开。
- **teardown**：recipe 的 `teardown` 是一串步骤，写法和任务里的步骤一样，在任务之后执行，不论任务正常结束、出错还是被取消；仪器没打开时运行根本没有开始，也就没有 teardown。开始时发 `teardown` 事件。某一步出错时报 `run_error.teardown_step_failed`，其余步骤照样执行，运行以 `TeardownFailed` 失败（被取消的运行也算失败，因为仪器可能停在不安全的状态），但不覆盖原来的错误。全部步骤限时 20 秒，超时报 `teardown_timed_out`，还没开始的步骤不再执行。预编译也检查 teardown 的步骤，诊断里写作 "teardown step N"。`operor run` 和 operord 的行为相同。
- **交互会话**（`src/executor/InstrumentSession.zig`，协议见 5.3）：`session.open`、`session.close`、`session.set`、`session.write`、`session.read`、`session.query`。会话和运行一样，先在注册表里占用仪器，再加 VISA 独占锁。会话属于打开它的连接，连接断开（包括客户端崩溃）时自动关闭，GUI 崩溃不会让仪器一直被占着。会话编号在 operord 内唯一，所以冲突信息里的 `session N (客户端名)` 不会混淆。
- **REPL**（`src/repl.zig`）：命令处理和连接的命名、选择只有一份，仪器通过后端访问：`RemoteBackend` 用 operord 的会话，`LocalBackend` 在本进程里打开仪器（同样经过注册表和 VISA 锁）。`operor repl` 能连上 operord 的 socket 就用 operord（服务管理器按需拉起的也算），这样不会和正在执行的 recipe 抢仪器；连不上时用进程内方式，Windows 上也不去启动 operord。用 operord 时 REPL 启动时会说明，`--visa-lib` 被忽略（operord 自己加载 VISA）；operord 中途退出时 REPL 报 "lost the connection to operord" 并以 1 退出。两种方式下 REPL 的输出相同。

## 8. 客户端

### 8.1 operor 命令行

| 命令 | 说明 |
|---|---|
| `operor run …` | 不变，在自己的进程里执行，不经过 operord |
| `operor submit -d <dir> <recipe> [--dry-run] [--attach]` | 交给 operord 执行，打印运行 ID 后返回；`--attach` 表示提交后直接 attach |
| `operor ps` | 列出运行及其状态 |
| `operor attach <id>` | 显示运行的输出，格式和 `operor run` 相同；运行结束时以运行的结果作为退出码 |
| `operor stop <id>` | 取消运行 |
| `operor rm <run>...` | 删除已结束的运行及其记录，不碰测量数据 |
| `operor daemon start\|stop [--cancel-runs]\|status\|install\|uninstall` | 启动 operord、关闭它（等它退出才返回）、查看它的状态；让服务管理器按需启动它，或者撤销（6.2）。operord 没在运行时 `status` 以 1 退出 |

- 都已实现（`src/cli/`），通过 `protocol.Client` 连接。operord 没在运行时，`submit`、`ps`、`attach`、`stop`、`rm` 在 Windows 上会启动它，在 Linux、macOS 上说明怎样让服务管理器启动它（6.2）。
- 在 `attach` 里按 Ctrl-C 只会断开，不会停止运行。误按一下 Ctrl-C 不应该停掉跑了一整晚的测量，要停止就显式执行 `operor stop`。
- `attach` 从第一个事件开始显示，用的是 `operor run` 的 `TextRenderer`，所以输出和 `operor run` 逐字节相同（缓冲区占用等随时序变化的数字除外）。运行失败时以 1 退出，并在 stderr 写出错误名。
- `submit --attach` 把运行 ID 写到 stderr，stdout 和 `operor run` 一样。
- `ps` 和 `attach` 支持 `--json`：`ps --json` 每行一个运行，`attach --json` 每行一个 `run.event` 的参数。

`operord` 本身只有少量选项：`--visa-lib <path>` 和 `--idle-timeout <秒>`。目录用 `OPEROR_RUNTIME_DIR`、`OPEROR_STATE_DIR` 覆盖，必须是绝对路径。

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
- **生命周期**（已实现）：第二个 operord 实例报错退出、有残留 socket 文件时能正常启动（`RuntimeDir.zig`）；空闲超时后自动退出，有客户端连着时不退出；重启后从 `runs/` 读回已结束的运行，事件和 `run.get` 的结果都和原来一样；运行途中被停掉的运行记为 `OperordExited`，事件日志里写了一半的行被截掉；删除运行时目录也删掉（`Server.zig`）。另有事件日志落盘和读回、日志文件轮转、空闲计时的单元测试。
- **端到端**：三种启动方式都跑过。
  - 在终端里直接运行：SIGHUP 正常关闭并取消运行，不会空闲退出，残留的 socket 被替换，第二个实例被拒绝。
  - 模拟 systemd 的 socket 激活（在 fd 3 上交出监听 socket，并设置 `LISTEN_PID`/`LISTEN_FDS`）：operord 接过 socket 并标明是服务管理器启动的；手动运行的 operord 不抢这个 socket；空闲退出后 socket 文件留给服务管理器。
  - 真实的 launchd（`operor daemon install`/`uninstall`）：launchd 拉起的 operord 父进程是 1；`daemon stop` 之后下一个连接拉起新进程；卸载后 agent 不再加载。
  - 另外还有：`events.jsonl` 和 `attach --json` 一致；kill -9 之后记为失败；`rm`；几个命令共用一个输出文件。
  
  真实的 systemd 没有跑过。这些检查目前是开发时手动跑的脚本，还没有进 CI。
- **仪器**（已实现）：注册表、`set` 的单元测试；teardown 在任务结束和取消之后都执行，出错的步骤被报告、其余照样执行；预编译检查 teardown；会话在没有 VISA 时返回 `setup_failed`、不存在的会话返回 `session_not_found`（`Server.zig`）；REPL 的命令处理用模拟后端测试；`data` 的 base64 往返。
  
  端到端用 NI-VISA 和一个 TCP 上的假 SCPI 仪器（`TCPIP0::127.0.0.1::5025::SOCKET`）手动跑过：REPL 经 operord 收发；REPL 占着仪器时提交运行，报出是哪个会话；kill -9 掉 REPL 之后会话被关闭，运行能开始；运行占着仪器时 REPL 打不开它，报出运行 ID；同时在另一个进程里 `operor run` 被 VISA 锁挡住；operord 关闭后 REPL 报告断开；没有 operord 时 REPL 在本进程打开仪器，用别的写法再打开同一台时报冲突；二进制块经 base64 原样返回；超时和错误的设置在两种方式下输出相同；取消运行后 teardown 的命令确实发到了仪器。这些检查还没有进 CI。
- **内存**：连续启动、结束几十个运行，用 `std.testing.allocator` 检查泄漏。
- **Windows**：CI 现在只在 Ubuntu 上跑测试，Windows 只做交叉编译。socket 相关的代码至少要在 Windows 上实际跑一遍，或者给 CI 加一个 Windows 测试任务。

## 10. 实施顺序

每一步单独合并，合并时测试全部通过：

1. **core 改造**（第 4 节，已完成）：Run 句柄、按运行取消（包括 Windows Ctrl-C）、事件接口和文本渲染、诊断 Reporter、帧订阅接口、按运行分配内存。不引入 operord，CLI 输出不变。
2. **前台运行的 operord 和协议**（第 5 节、6.1、8.1，已完成）：新增 `operord` 可执行文件、`src/protocol/` 和 `src/daemon/`；实现 `hello`、`daemon.status`、`daemon.shutdown`、`run.*`、`resources.list`、`recipe.preview`；`operor` 增加 `submit`、`ps`、`attach`、`stop`；单实例锁；配 dry-run 集成测试。Windows 最低版本也在这一步提到了 1803。
3. **生命周期**（6.2 到 6.6，已完成）：由服务管理器按需启动（`operor daemon install|uninstall`）、空闲退出、运行记录落盘和读回、operord 日志、`operor daemon start|stop|status` 和 `operor rm`、关闭时最多等 30 秒、发布包和安装脚本加入 operord。和原计划不同的地方：operord 不再由客户端在后台启动，而是由 systemd、launchd 按需启动，只有 Windows 由客户端启动（6.2）；没有 `operord.json`（6.1），改为 `daemon.status`、`daemon.shutdown` 不要求 `hello`；运行记录一直保留到 `operor rm`（第 11 节）。
4. **仪器**（第 7 节，已完成）：注册表、VISA 独占锁、teardown、交互会话，REPL 改用 operord。和原计划不同的地方：锁由 `viOpen` 直接加，没有绑定 `viLock`；会话多了 `session.set`，收发的数据可以是 base64；`plan` 事件改在运行准备好之后才发，准备失败时不再先打印计划。
5. **GUI**（8.3）。
6. **以后按需要再做**：系统级服务（开机启动、不依赖用户登录）和 Windows 服务、运行队列、远程访问（TLS 加 token）、每个运行一个子进程。

README 的 Requirements 还要写明 Windows 最低版本是 Windows 10 1803（5.1）。

## 11. 风险与待定事项

- **单进程风险**：所有运行都在 operord 这一个进程里，VISA 驱动崩溃或 operor 自身的 bug 会让所有运行一起中断。缓解办法是以后让 operord 为每个运行启动一个 worker 子进程，operord 只负责管理和转发，协议不用改。
- **版本不一致**：`operor` 和 `operord` 一起发布、一起安装，但升级后旧的 operord 进程可能还在运行。协议版本不同时 `hello` 失败，客户端用 `daemon.status` 问出对方的版本，提示先 `operor daemon stop`；协议相同、只是版本号不同时照常工作，`operor daemon status` 列出两边的版本，旧进程空闲退出后自然换成新版本。没有做自动重启：那要在客户端里替用户关掉一个可能有人在用的 operord。
- **系统睡眠**：README 提醒实验期间要防止电脑睡眠。operord 可以在有运行进行时主动阻止系统睡眠（macOS 用 IOPMAssertion，Windows 用 `SetThreadExecutionState`）。
- **运行记录只增不减**：记录一直保留到 `operor rm`，`ps` 的列表和 `runs/` 会越来越大。每条记录通常很小，但长时间的 dry-run 每条命令一个事件，`events.jsonl` 可能很大。本进程启动的运行在结束后仍占着内存（流水线缓冲等），直到删除或 operord 退出；从磁盘读回的运行只占少量内存。
- **Windows**：operord、socket 和 Ctrl-C 处理在 Windows 上只交叉编译过，没有实际运行过。
- **会话的读写会阻塞**：VISA 的读写是阻塞调用，一个连接上的请求按顺序处理。会话正在读一个迟迟不回应的仪器时，这个连接要等读写超时才能处理下一条请求；客户端断开或 operord 关闭时，也要等它结束才关闭会话。超时由会话的 `timeout_ms` 决定。
- **大块数据**：一次 `session.read` 读到的数据编码后超过 1 MiB 时，operord 回复 `internal_error`，这些数据就丢了。REPL 本来就不适合读大块数据，读波形应该写进 recipe。

已知问题：Zig 0.17.1 的 `std.debug.captureCurrentStackTrace` 会用可取消的锁锁住 std.debug 的模块表。分配器在 Debug 构建下默认记录调用栈，锁有争用时，它会拿走正在分配内存的任务尚未处理的取消请求，并丢掉 `error.Canceled`；那个任务就再也不知道自己被取消了。实际表现是测试里 operord 关闭时偶尔卡住：连接任务停在 socket 读上，`Group.cancel` 一直等它。为此 `operor` 和 `operord` 都通过 `src/process_init.zig` 启动：内容和 `std.process.Init` 相同，只是分配器不记录调用栈（Debug 构建仍然检查泄漏）。测试里的服务端也这样配置。等 std.debug 在这里屏蔽取消（它的其他函数已经用 `swapCancelProtection(.blocked)` 这样做）后去掉这层。

待定：

- `api_port` 默认绑定地址改成 `127.0.0.1`，会影响现在从别的机器访问的用户。
- 仪器会话每次运行都开关，还是由 operord 保持。
- operord 是否负责阻止系统睡眠。
