# 7. 仪器管理

属于 [operord 设计](../daemon.md)。

以下都已实现（第 4 步）。

- **InstrumentRegistry**（`src/executor/InstrumentRegistry.zig`）：按资源地址登记每台仪器被谁占用。它在 `Env` 里，同一进程的运行和交互会话共用。运行在 `init` 时一次申请它用到的全部仪器，要么全部占到，要么一台也不占；有冲突时 `run.start` 失败，`setup_error.instrument_in_use` 写明是哪台仪器、被哪个运行（`run 20261119-092230-1`）或会话（`session 3 (operor 0.5.0)`）占用。为了在冲突信息里写出运行 ID，operord 在准备运行之前先预留 ID 和目录，准备失败时再删掉。比较之前先规范化地址：用 `viParseRsrcEx` 展开别名、补全省略的部分，再转成大写；VISA 解析不了的地址直接转大写。以后可以改成排队等待。
- **会话开关时机**：和以前一样，运行开始时打开仪器，结束时关闭；关闭在 teardown 之后、报告最终状态之前，所以客户端看到运行结束时，仪器已经可以给下一个运行用了。
- **VISA 独占锁**：`viOpen` 直接带 `VI_EXCLUSIVE_LOCK` 和 `VI_TMO_IMMEDIATE`，拿不到锁立即失败（`error.InstrumentLocked`），锁随 `viClose` 释放，所以不需要另外绑定 `viLock`/`viUnlock`。本机其他 VISA 程序（NI MAX、pyvisa 脚本、另一个终端里的 `operor run`）这时都不能操作这台仪器，报错是 "another program or VISA session is using it"。VISA 实现不支持给某类资源加锁（`VI_ERROR_NSUP_OPER`）时退回不加锁打开。
- **teardown**：recipe 的 `teardown` 是一串步骤，写法和任务里的步骤一样，在任务之后执行，不论任务正常结束、出错还是被取消；仪器没打开时运行根本没有开始，也就没有 teardown。开始时发 `teardown` 事件。某一步出错时报 `run_error.teardown_step_failed`，其余步骤照样执行，运行以 `TeardownFailed` 失败（被取消的运行也算失败，因为仪器可能停在不安全的状态），但不覆盖原来的错误。全部步骤限时 20 秒，超时报 `teardown_timed_out`，还没开始的步骤不再执行。预编译也检查 teardown 的步骤，诊断里写作 "teardown step N"。`operor run` 和 operord 的行为相同。
- **交互会话**（`src/executor/InstrumentSession.zig`，协议见 5.3）：`session.open`、`session.close`、`session.set`、`session.write`、`session.read`、`session.query`。会话和运行一样，先在注册表里占用仪器，再加 VISA 独占锁。会话属于打开它的连接，连接断开（包括客户端崩溃）时自动关闭，GUI 崩溃不会让仪器一直被占着。会话可以带 adapter 打开（Web UI 的仪器面板这样做）：终止符、超时等按 adapter 的 `instrument` 设置，`call` 按命令名收发，参数的检查和格式化、响应的解析都和运行共用代码（`compileCommand`、`compileStepArgs`、`src/executor/response.zig`）。会话编号在 operord 内唯一，所以冲突信息里的 `session N (客户端名)` 不会混淆。终止符最多 4 字节，只在 `src/instrument.zig` 的 `Termination.init` 检查：adapter 里更长的是诊断 `termination_too_long`，运行和会话都不用这个 adapter；`session.set` 给的更长的返回 `instrument_error`。
- **REPL**（`src/repl.zig`）：命令处理和连接的命名、选择只有一份，仪器通过后端访问：`RemoteBackend` 用 operord 的会话，`LocalBackend` 在本进程里打开仪器（同样经过注册表和 VISA 锁）。`operor repl` 能连上 operord 的 socket 就用 operord（服务管理器按需拉起的也算），这样不会和正在执行的 recipe 抢仪器；连不上时用进程内方式，Windows 上也不去启动 operord。用 operord 时 REPL 启动时会说明，`--visa-lib` 被忽略（operord 自己加载 VISA）；operord 中途退出时 REPL 报 "lost the connection to operord" 并以 1 退出。两种方式下 REPL 的输出相同。
