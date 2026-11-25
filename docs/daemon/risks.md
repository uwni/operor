# 11. 风险与待定事项

属于 [operord 设计](../daemon.md)。

- **单进程风险**：所有运行都在 operord 这一个进程里，VISA 驱动崩溃或 operor 自身的 bug 会让所有运行一起中断。缓解办法是以后让 operord 为每个运行启动一个 worker 子进程，operord 只负责管理和转发，协议不用改。
- **版本不一致**：`operor` 和 `operord` 一起发布、一起安装，但升级后旧的 operord 进程可能还在运行。协议版本不同时 `hello` 失败，客户端用 `daemon.status` 问出对方的版本，提示先 `operor daemon stop`；协议相同、只是版本号不同时照常工作，`operor daemon status` 列出两边的版本，旧进程空闲退出后自然换成新版本。没有做自动重启：那要在客户端里替用户关掉一个可能有人在用的 operord。
- **系统睡眠**：[命令行的说明](../cli.md)提醒实验期间要防止电脑睡眠。operord 可以在有运行进行时主动阻止系统睡眠（macOS 用 IOPMAssertion，Windows 用 `SetThreadExecutionState`）。
- **运行记录只增不减**：记录一直保留到 `operor rm`，`ps` 的列表和 `runs/` 会越来越大。到几千条时，`run.list` 和 `runs.subscribe` 的结果会超过一条消息的 1 MiB，`ps` 和页面就列不出来了（页面会说明原因）。每条记录通常很小，但长时间的 dry-run 每条命令一个事件，`events.jsonl` 可能很大。本进程启动的运行在结束后仍占着内存（流水线缓冲等），直到删除或 operord 退出；从磁盘读回的运行只占少量内存。
- **Windows**：operord、socket 和 Ctrl-C 处理在 Windows 上只交叉编译过，没有实际运行过。
- **会话的读写会阻塞**：VISA 的读写是阻塞调用，一个连接上的请求按顺序处理。会话正在读一个迟迟不回应的仪器时，这个连接要等读写超时才能处理下一条请求；客户端断开或 operord 关闭时，也要等它结束才关闭会话。超时由会话的 `timeout_ms` 决定。
- **大块数据**：一次 `session.read` 读到的数据编码后超过 1 MiB 时，operord 回复 `internal_error`，这些数据就丢了。REPL 本来就不适合读大块数据，读波形应该写进 recipe。
- **构建要用 Node**：`zig build` 要调用 npm，CI、发布和开发都要装 Node；只改 Zig 代码时可以用 `-Dweb=false`。npm 的依赖要单独跟进更新。
- **界面没有自动测试**：Vitest 测得到流程图和 YAML 的转换这类逻辑，测不到界面交互，界面的问题只能在浏览器里手动发现。
- **流程图改写 YAML**：保存时整个文件经 `yaml` 库写一遍：注释、顺序和引号都保留，flow 列表统一写成 `[1, 2]`；改过的部分按库的风格输出，可能和手写的格式不同。
- **面板的定时读**：读数多、间隔短时会占满仪器和连接。按 adapter 生成的面板里读数不定时读，打开定时读时默认每秒一次；一个面板同时只有一个请求，用户的操作排在定时读前面。
- **假 VISA 库**（`zig build fake-visa`）：不支持异步读写和事件，带 parallel 步骤的 recipe 在它上面会失败。
- **诊断那一行的拼法有两份**：措辞都在共用的表里（8.3.7），但诊断那一行由位置、上下文和源码片段拼成，拼法在 `diagnostic.write` 和页面里各写一份，改一边要记得改另一边。
- **曲线只有实时数据**：打开页面之前的帧画不出来，运行结束后刷新页面，曲线就没了；完整的数据只在文件 sink 里。
- **浏览器**：实验室电脑上要有近几年的浏览器；Windows 10 LTSC 自带的浏览器够不够新，要在实际的电脑上确认。

已知问题：Zig 0.17.1 的 `std.debug.captureCurrentStackTrace` 会用可取消的锁锁住 std.debug 的模块表。分配器在 Debug 构建下默认记录调用栈，锁有争用时，它会拿走正在分配内存的任务尚未处理的取消请求，并丢掉 `error.Canceled`；那个任务就再也不知道自己被取消了。实际表现是测试里 operord 关闭时偶尔卡住：连接任务停在 socket 读上，`Group.cancel` 一直等它。为此 `operor` 和 `operord` 都通过 `src/process_init.zig` 启动：内容和 `std.process.Init` 相同，只是分配器不记录调用栈（Debug 构建仍然检查泄漏）。测试里的服务端也这样配置。等 std.debug 在这里屏蔽取消（它的其他函数已经用 `swapCancelProtection(.blocked)` 这样做）后去掉这层。

待定：

- `api_port` 默认绑定地址改成 `127.0.0.1`，会影响现在从别的机器访问的用户。
- 仪器会话每次运行都开关，还是由 operord 保持。
- operord 是否负责阻止系统睡眠。
- Web UI 的曲线要不要历史数据：可以由 operord 为每个运行保留抽样后的帧，或者从文件 sink 读回。
- 有了 Web UI 之后，`api_port` 还要不要保留。
