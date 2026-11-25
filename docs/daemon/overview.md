# 概述

属于 [operord 设计](../daemon.md)。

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

## 3. 总体结构

```text
operor（CLI）─┐                          ┌─ operor web（8.3）─ 浏览器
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
| `src/protocol/` | 双方交换的全部数据：事件和诊断的类型、JSON-RPC 消息、方法和通知、各个目录的位置，以及一个简单的客户端 `Client`。单独做成一个只依赖 std、serde 和 known-folders 的模块，`operor` 和 `operord` 共用；客户端引用它不会把 VISA 和 translate-c 带进来 |
| `src/web/`、`web/` | Web UI（8.3，第 5 步）：`src/web/` 是 `operor web` 的网关（HTTP、鉴权、把 WebSocket 转发给 operord、读写文件），`web/` 是前端（Svelte 项目） |

## 10. 实施顺序

每一步单独合并，合并时测试全部通过。第 1 到 4 步（core 改造、operord 和协议、生命周期、仪器）已完成，现在的做法见第 4 到 7 节，过程见 git 历史。

5. **Web UI**（8.3）。分三次合并：
   - 基础（已完成，2026-11-23）：`operor web` 的网关和鉴权、前端的构建（npm、Vite、生成协议类型）、协议版本 2 和 `runs.subscribe`、运行列表和运行详情（事件、实时值、曲线、停止和删除）。
   - 流程图（已完成，2026-11-24）：`adapters.describe`、`recipe.preview` 的 `source`、读写文件的接口、编辑器（打开、编辑、校验、保存、运行）。
   - 仪器面板（已完成，2026-11-24）：`session.open` 带 adapter 和 `session.call`（先拆开响应的解析）、面板（控件、读数的样式、定时读、原始命令）、面板文件。
   - REPL 页面（已完成，2026-11-25）：网关的 `/repl` 运行 `operor repl` 的 REPL，`LineEditor` 改为也能从字节流读按键（页面的终端），页面用 xterm.js。
6. **以后按需要再做**：系统级服务（开机启动、不依赖用户登录）和 Windows 服务、运行队列、远程访问（网关监听其他地址并加上 TLS，沿用 8.3.2 的 token，选文件限制在某个根目录下）、每个运行一个子进程。
