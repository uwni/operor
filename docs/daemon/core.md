# 4. core 改造（第 1 步，已实现）

属于 [operord 设计](../daemon.md)。

这一部分不涉及 operord。

## 4.1 Run 句柄（`src/executor/Run.zig`）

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
- `Env`（`src/executor/Env.zig`）放进程级的共享资源：`io`、第一次需要时才加载的 VISA 和资源管理器，以及仪器注册表（第 7 节）。
- `RunSpec` 描述"运行什么"；VISA 库的路径在 `Env` 里。

## 4.2 按运行取消

- 停止标志放进每个运行的 `SamplerState`；帧缓冲溢出时设置的也是本运行的标志。
- Ctrl-C 处理放在 `src/interrupt.zig`：`watch(T, context, handler, options)` 在 Ctrl-C（可选再加 SIGTERM）时调用 `handler(context)`，`unwatch` 恢复原来的处理方式。`operor run` 用它调用当前运行的 `cancel()`，operord 用它请求关闭。
- Windows 通过 `SetConsoleCtrlHandler`（std 没有封装，自己声明）也做到了按 Ctrl-C 正常停止。这部分只在交叉编译时检查过，还没在 Windows 上实际运行。

## 4.3 事件（`src/protocol/event.zig`）

| 事件 | 内容 | `operor run` 打印的文本 |
|---|---|---|
| `plan` | 预计迭代次数（可能未知）、数据文件与 SQLite 文件（可选）；运行准备好之后才发 | `[PLAN] Expected iterations: …`、`[PLAN] Data file: …`、`[PLAN] SQLite file: …` |
| `task` | 任务序号和名字 | `[task] <name>` |
| `dry_run` | 适配器名和渲染后的命令 | `[dry-run] psu.yaml -> VOLT 5,(@1,2)` |
| `live` | 当前任务和 echo 变量的值 | 终端底部的实时显示区 |
| `warning` | 缓冲区使用率过高、帧溢出、帧缓冲已满、事件丢失、SQLite 写入受阻重试/恢复/缓冲满、采样线程提权被拒、缓冲大小自动调整 | `[WARN] …` / `[INFO] …`，有的附带 `[HINT] …` |
| `setup_error` | 打不开适配器目录、加载不了 VISA、打不开仪器、仪器被别的运行或会话占用、数据文件已存在或建不了、SQLite 存储不可用或准备失败 | `error: …` |
| `diagnostic` | recipe 或适配器的问题（见 4.4） | `error: '<file>' …` |
| `run_error` | 运行中的错误：文件/数据库 sink 写入失败、teardown 的步骤出错或超时 | `[ERROR] …` |
| `summary` | 缓冲区容量、最大和当前使用量、溢出次数 | `[SUMMARY] …` |
| `teardown` | recipe 的 teardown 开始执行（第 7 节） | `[teardown]` |
| `state` | 新状态；运行的最后一个事件总是终态 | 无 |

- 事件类型在第 2 步移到了 protocol 模块：operord 把它们原样序列化发给客户端，客户端（包括 `operor attach`）解析回同样的类型。`src/executor/event.zig` 只保留 `EventSink` 和把诊断转成事件的 `DiagnosticEvents`。
- 事件里的错误是错误名（字符串，如 `"FileNotFound"`），不是 `anyerror`，这样事件转成 JSON 再还原不会丢信息。加载不了 VISA 时，事件只带 `path` 和 `symbol`，由 `symbol` 是否为空区分"找不到库"和"缺少函数"。
- `EventSink` 的写法和 `std.mem.Allocator` 一样：`ptr` 指向实现，`vtable` 放它的函数。它的调用不会并发；事件只在调用期间有效，要保留就用 `Event.clone` 深拷贝。
- `TextRenderer`（`src/executor/TextRenderer.zig`）把事件渲染成原来的文本，并管理终端的实时显示区。operord 的 sink 是 5.4 的事件日志。
- 运行中的事件经 `EventQueue` 交给事件线程。改造前的日志队列是单生产者队列，但采样线程、监控线程和 sink 线程都会往里写，是一个数据竞争。`EventQueue` 基于 `std.Io.Queue`（多生产者、多消费者）：生产者用不阻塞的 `put`，队列满时丢弃并计数；事件线程阻塞在 `get` 上，运行结束时关闭队列，不再轮询。
- `TextRenderer` 每处理一个事件就 flush 一次。改造前运行期间不 flush，输出要攒满 1 KB 的缓冲才会出现在终端上。

## 4.4 诊断

- `recipe.precompile` 接收 recipe 的路径、可选的内容（`source`，编辑器检查还没保存的内容时给出）和一个 `Reporter`。`Run.precompile` 打开适配器目录并预编译，打不开目录时发 `setup_error` 事件，recipe 的问题经 `DiagnosticEvents` 发成 `diagnostic` 事件。`Run.init`、`operor run --preview` 和 operord 的 `recipe.preview` 都走这条路；原来接收 writer 的 `precompilePathFromAdapterDir` 已删除。
- 事件引用的是预编译期间的内存，需要保留的 sink 用 `Event.clone` 复制。
- 诊断的文本格式抽成了 `diagnostic.write`，原来的 `Diagnostics` 和渲染器共用。它的词在 `src/diagnostic_line.zon` 和 `src/diagnostic_messages.zon`，页面用同样的表拼出同样的一行（8.3.7）。
- 诊断的数据类型（`Diagnostic`、`Message` 等）在第 2 步移到了 `src/protocol/diagnostic.zig`，`src/diagnostic.zig` 重新导出它们并保留 `Reporter` 和渲染。JSON 里是完整的结构：严重级别、任务和步骤序号（parallel 步骤里的步骤另带所在 parallel 步骤的序号 `group_idx`，`step_idx` 是它在 parallel 步骤里的序号）、仪器/适配器/命令/参数/变量名、出错的源码片段、片段内的字节范围（`span`，按 UTF-8 的字节）、消息种类（`message.kind`）及其参数。序号和 recipe 里列表的下标一样从 0 开始，文字里从 1 数（`protocol.ordinal`，8.3.7）。`operor attach` 用和 `operor run` 相同的代码渲染，页面用同样的表。
- 还没有行号和列号：表达式等片段只记录了片段内的位置，预编译不知道片段在 YAML 文件里的行列。

## 4.5 帧订阅（`src/executor/pipeline/hub.zig`）

- `Hub` 从 `src/api/` 移进流水线，不再和 WebSocket 绑在一起。`Run.subscribeFrames` 返回一个 `Subscription`：独立的有界队列，可以用 `receive` 等待；运行结束、所有帧都送达后自动关闭。
- 只有设置了 `pipeline.api_port` 或 `RunSpec.frame_subscriptions` 的运行才创建 `Hub`，`operor run` 不会多开线程。
- `Subscription` 基于 `std.Io.Queue`：hub 推送时不阻塞，队列满时新到的帧被丢弃并计数（`droppedCount`），从不拖慢采样；订阅者用 `receive` 等待并一次取走所有已到的帧（可取消），运行结束、帧都取完后返回 `error.Closed`。Hub 内部的转发队列也换成了 `std.Io.Queue`，广播线程不再轮询。
- `ApiServer` 改为通过订阅取数据。accept 循环是一个 `io.concurrent` 任务，连接放进 `std.Io.Group`，停止时取消它们并等它们结束，不再需要连自己一次来唤醒 accept，也不再手动记录和回收连接线程。改造前连接线程是 detach 的，服务停止、`Hub` 释放后它们还可能访问已释放的内存；一次性的 CLI 停止后进程马上退出，所以看不出问题，但在 operord 里会出错。

## 4.6 内存

一个运行的所有分配都在 `deinit` 后释放。测试 "many runs in one process leave nothing behind" 在同一个进程里连续执行 20 个带 echo 和帧订阅的运行，由 `std.testing.allocator` 检查泄漏。
