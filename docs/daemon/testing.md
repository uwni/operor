# 9. 测试

属于 [operord 设计](../daemon.md)。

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
- **Web UI**（第 5 步）：
  - 已实现：读 WebSocket 帧的单元测试（分片中间夹着 ping、关闭、超长、不是 UTF-8、二进制、没有掩码，`src/web/websocket.zig`）。网关和真的服务端一起测（`src/web/Gateway.zig`，用 websocket.zig 的客户端）：页面和 `/api/info` 只回应自己的 `Host`，`/api/info` 要 token，返回协议版本和消息的措辞表；token 不对、`Origin` 不对时握手被拒；经网关完成 `hello`；关掉 WebSocket 后 operord 那边的连接也断开（`daemon.status` 的 `clients`）。`runs.subscribe`（`Server.zig`）：先拿到列表，再收到别的客户端启动的运行、取消和删除。前端用 Vitest 测事件的文字（诊断的占位符、位置、摘要）和帧的数值转换。
  - 在真实的浏览器里手动跑过（2026-11-23，内置浏览器，临时目录里的 operord）：页面打开后 token 从地址栏消失；命令行 `submit` 的 dry-run 立刻出现在列表里；运行中打开详情，事件从第一条补齐，实时值和曲线跟着更新，结束后状态、时间和按钮随之变化；在页面上停止、删除运行；`daemon stop` 后页面显示原因并重连，operord 再启动后自动恢复，列表从磁盘读回；token 不对时页面说明原因；深色模式；用替身的 `open` 确认浏览器只拿到跳转文件的路径，文件权限 0600，Ctrl-C 后被删掉、以 0 退出；Vite 开发服务器转发的握手成功，直接用别的 `Origin` 连仍被拒。
  - 流程图（第二次合并）：网关列目录和读写文件，别的文件、相对路径、没有 token 时被拒（`gateway_test.zig`）；`adapters.describe` 的顺序、类型、选项、默认值和略过的 adapter 与命令（`adapter_info.zig`），经 operord 的 `adapters.describe` 和带 `source` 的 `recipe.preview`，诊断带着任务和步骤的序号（`connection_test.zig`）。Vitest（`web/src/lib/recipe/recipe.test.ts`）：示例 recipe 读进来再写回内容不变；编辑后注释还在、只改了被编辑的部分；移动、插入和删除；连线时声明变量，对象结果按字段声明；排版不重叠、拖放落在最里层的列表。
  - 在浏览器里手动跑过（2026-11-24，`operor web` 和临时目录里的 operord）：打开示例 recipe 的副本，自动找到 adapter 目录；改参数、拖入和移动步骤、连线（含对象结果的字段）、按 Delete 删除；写错变量时节点标红、侧栏列出和 `operor run` 一样的诊断、运行按钮不可用；保存后的文件只多了改动的部分；从编辑器 dry-run 并跳到运行详情；新建 recipe 并从零做出一个能通过检查的 recipe。
  - 还没有（最后一次合并）：`session.call`；面板在假 SCPI 仪器上的手动测试。真正的 Windows 上还没跑过 `operor web`（打开浏览器用 `ShellExecuteW`），只交叉编译过。
- **内存**：连续启动、结束几十个运行，用 `std.testing.allocator` 检查泄漏。
- **Windows**：CI 现在只在 Ubuntu 上跑测试，Windows 只做交叉编译。socket 相关的代码至少要在 Windows 上实际跑一遍，或者给 CI 加一个 Windows 测试任务。
