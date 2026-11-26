# 9. 测试

属于 [operord 设计](../daemon.md)。

dry-run 不接触硬件，下面的测试都能在现在的 CI（Ubuntu）上跑：

- **Run 句柄**（已实现，`src/executor/run_test.zig`）：dry-run recipe 的启动、等待和取消；两个运行同时进行，取消其中一个不影响另一个；事件顺序正确。开始不了的运行报出 recipe 的问题和打不开的 adapter 目录（`setup_test.zig`）。
- **CLI 输出**：现有测试检查的文本保持不变。
- **协议**（已实现，`src/daemon/connection_test.zig`）：在测试里启动服务端，目录指向临时目录，通过真实的 socket 和 `protocol.Client` 调用各个方法：一个客户端收到 dry-run 的全部事件，另一个客户端用 `from_seq` 续订，事件没有缺口也没有重复；`hello` 之前的请求、协议版本不同、相对路径、recipe 有错、运行中删除或关闭、取消运行；关闭时有订阅和帧推送正在进行（`Server.zig`）。另有事件日志、运行 ID、协议消息的单元测试。
- **生命周期**（已实现）：第二个 operord 实例报错退出、有残留 socket 文件时能正常启动（`RuntimeDir.zig`）；空闲超时后自动退出，有客户端连着时不退出；重启后从 `runs/` 读回已结束的运行，事件和 `run.get` 的结果都和原来一样；运行途中被停掉的运行记为 `OperordExited`，事件日志里写了一半的行被截掉；删除运行时目录也删掉（`Server.zig`）。之前的 operord 写的记录读回时补上缺的字段，事件日志只改写一次，`operor attach` 和页面对它们打印的一样（`src/daemon/stored_test.zig` 和 `web/src/lib/events.test.ts` 用同一份 `src/daemon/old_events.json`）。另有事件日志落盘和读回、日志文件轮转、空闲计时的单元测试。
- **端到端**：三种启动方式都跑过。
  - 在终端里直接运行：SIGHUP 正常关闭并取消运行，不会空闲退出，残留的 socket 被替换，第二个实例被拒绝。
  - 模拟 systemd 的 socket 激活（在 fd 3 上交出监听 socket，并设置 `LISTEN_PID`/`LISTEN_FDS`）：operord 接过 socket 并标明是服务管理器启动的；手动运行的 operord 不抢这个 socket；空闲退出后 socket 文件留给服务管理器。
  - 真实的 launchd（`operor daemon install`/`uninstall`）：launchd 拉起的 operord 父进程是 1；`daemon stop` 之后下一个连接拉起新进程；卸载后 agent 不再加载。
  - 另外还有：`events.jsonl` 和 `attach --json` 一致；kill -9 之后记为失败；`rm`；几个命令共用一个输出文件。
  
  真实的 systemd 没有跑过。这些检查目前是开发时手动跑的脚本，还没有进 CI。
- **仪器**（已实现）：注册表、`set` 的单元测试；teardown 在任务结束和取消之后都执行，出错的步骤被报告、其余照样执行；预编译检查 teardown；会话在没有 VISA 时返回 `setup_failed`、不存在的会话返回 `session_not_found`，终止符过长的 adapter 和相对的 `adapter_dir` 被会话和运行以同样的方式拒绝（`session_test.zig`）；REPL 的命令处理用模拟后端测试，同一台仪器的另一种写法由 REPL 自己拒绝，`list` 按规范名标出它；`session.open` 和 `resources.list` 给出规范名（`session_test.zig`）；`data` 的 base64 往返。
  
  端到端用 NI-VISA 和一个 TCP 上的假 SCPI 仪器（`TCPIP0::127.0.0.1::5025::SOCKET`）手动跑过：REPL 经 operord 收发；REPL 占着仪器时提交运行，报出是哪个会话；kill -9 掉 REPL 之后会话被关闭，运行能开始；运行占着仪器时 REPL 打不开它，报出运行 ID；同时在另一个进程里 `operor run` 被 VISA 锁挡住；operord 关闭后 REPL 报告断开；没有 operord 时 REPL 在本进程打开仪器，用别的写法再打开同一台时报冲突；二进制块经 base64 原样返回；超时和错误的设置在两种方式下输出相同；取消运行后 teardown 的命令确实发到了仪器。这些检查还没有进 CI。
- **Web UI**（第 5 步）：
  - 已实现：读 WebSocket 帧的单元测试（分片中间夹着 ping、关闭、超长、不是 UTF-8、二进制、没有掩码，`src/web/websocket.zig`）。网关和真的服务端一起测（`src/web/gateway_test.zig`，用 websocket.zig 的客户端）：页面和 `/api/info` 只回应自己的 `Host`，`/api/info` 要 token，返回协议版本和消息的措辞表（包括诊断那一行的词）；token 不对、`Origin` 不对时握手被拒；经网关完成 `hello`；关掉 WebSocket 后 operord 那边的连接也断开（`daemon.status` 的 `clients`）。`runs.subscribe`（`connection_test.zig`）：先拿到列表，再收到别的客户端启动的运行、取消和删除。前端用 Vitest 测事件的文字和帧的数值转换。每种事件打印的每一行由 `src/executor/event_lines.json` 规定，`TextRenderer.zig` 和 `web/src/lib/events.test.ts` 都拿它比对：`visa_library` 的三种情形、跟在后面的 `[HINT]`、摘要各行的先后、诊断那一行的各部分和先后（含 parallel 步骤里的步骤、源码有非 ASCII 字符时的字节位置、字节位置超出片段时不写），失败的运行有没有错误名；只改一边，测试就失败。页面另记的状态变化和各行的级别只在 Vitest 里测。
  - 在真实的浏览器里手动跑过（2026-11-23，内置浏览器，临时目录里的 operord）：页面打开后 token 从地址栏消失；命令行 `submit` 的 dry-run 立刻出现在列表里；运行中打开详情，事件从第一条补齐，实时值和曲线跟着更新，结束后状态、时间和按钮随之变化；在页面上停止、删除运行；`daemon stop` 后页面显示原因并重连，operord 再启动后自动恢复，列表从磁盘读回；token 不对时页面说明原因；深色模式；用替身的 `open` 确认浏览器只拿到跳转文件的路径，文件权限 0600，Ctrl-C 后被删掉、以 0 退出；Vite 开发服务器转发的握手成功，直接用别的 `Origin` 连仍被拒。
  - 流程图（第二次合并）：网关列目录和读写文件，列表里每项带 `kind`，大写的 `.YAML` 也是 recipe，`/api/info` 给出面板文件的后缀，别的文件（包括 TOML 的 recipe）、相对路径、没有 token 时被拒，403 的文字和规则同出一处（`gateway_test.zig`）；`adapters.describe` 的顺序、类型、选项、带类型的默认值和略过的 adapter 与命令（`adapter_info.zig`），经 operord 的 `adapters.describe` 和带 `source` 的 `recipe.preview`，诊断带着任务和步骤的序号（`connection_test.zig`）；parallel 步骤里的问题：`src/executor/parallel_problem.yaml` 预编译出的诊断正是夹具 `event_lines.json` 里的那一条，带着 parallel 步骤的序号（`src/executor/setup_test.zig`），编辑器把它标在 parallel 步骤里的那一步上（`recipe.test.ts`）。Vitest（`web/src/lib/recipe/recipe.test.ts`）：示例 recipe 读进来再写回内容不变；编辑后注释还在、只改了被编辑的部分；移动、插入和删除；连线时声明变量，对象结果按字段声明；排版不重叠、拖放落在最里层的列表；折叠的组不排里面的步骤、统计它们的问题、拖进去的加在末尾；变量连线只画聚焦的节点和它们里面的步骤的；任务从左到右排、之间有箭头，拖动的任务按横向位置排进其他任务之间。参数的文字（`web/src/lib/args.test.ts`）：浮点参数输入 `1` 仍是浮点数，列表里的布尔值，带逗号的项，值和文字的往返；同样的文字，编辑器写进 recipe 的和面板发给 `session.call` 的是同一个值（`recipe.test.ts` 和 `InstrumentSession.zig` 用同一份 `src/executor/typed_args.json`）。
  - 在浏览器里手动跑过（2026-11-24，`operor web` 和临时目录里的 operord）：打开示例 recipe 的副本，自动找到 adapter 目录；改参数、拖入和移动步骤、连线（含对象结果的字段）、按 Delete 删除；写错变量时节点标红、侧栏列出和 `operor run` 一样的诊断、运行按钮不可用；保存后的文件只多了改动的部分；从编辑器 dry-run 并跳到运行详情；新建 recipe 并从零做出一个能通过检查的 recipe。2026-11-25 又试了变量连线和折叠：悬停或选中的节点才出现它的连线，移开就消失，“全部连线”开关，跨任务的连线横着连到右边的任务；任务从左到右排、标题之间有箭头；折叠 parallel 组和任务后显示步骤数和问题数，删掉前面的步骤后仍然折叠，双击节点库能加进折叠的任务；浅色和深色模式。
  - 仪器面板（第三次合并）：假的 VISA 库（`src/visa/fake.zig`，每个名字带 FAKE 的资源是一台记得自己设定值的 SCPI 仪器）经 `ResourceManager` 和 `Instrument` 收发、独占锁和找不到资源（`fake.zig`）；响应按 `read` 解析成值，运行把它们存进变量（`response.zig`、`step.zig`）；operord 用这个库带 adapter 打开会话，`session.call` 的参数格式化（bool、option、列表）、各种 `read` 的解析、缺参数和变量引用的诊断、响应对不上、没有 adapter 的会话、加载不了的 adapter、仪器被占用（`session_test.zig`）。Vitest（`web/src/lib/panel/panel.test.ts`）：参数的类型转换、读数的各部分和格式、报警、按 adapter 生成的布局、未放置的命令、面板文件的读写和宽松读取（类型不允许的样式和输入方式换成这个类型的默认值）。
  - 在浏览器里手动跑过（2026-11-24，`operor web` 和加载假 VISA 库的 operord）：选 adapter 和地址打开面板；数字框回车、开关、分段按钮、滑块发送命令；读数的数字、数码管、表盘、趋势、指示灯和对象的各字段（条形没有试）；全部读一次和每秒定时读；编辑布局后保存成面板文件，另一个页签按文件打开；移除、重新添加、移动部件；原始命令的写、查询，响应对不上时的提示；第二个页签打开同一台仪器时提示被哪个会话占用，释放后另一个页签可以占用；报警变红；浅色和深色模式；离开页面时 operord 关闭会话。117 个命令的 PMX adapter 也能生成面板。
  - REPL 页面：从终端发的字节读键（`tty.zig`），`LineEditor` 从字节流编辑行：左右键、退格、上下键的历史、Ctrl+U/A/K/C/D、宽字符（`LineEditor.zig`）；网关的 `/repl` 在假 VISA 库上打开、写、查询仪器，交互式 `open` 的序号经编辑器读，打开的仪器别人打不开、关掉 WebSocket 后能打开，`quit` 后网关以 1000 关闭 WebSocket，握手要 token 和本页的 `Origin`（`gateway_test.zig`）。Vitest（`web/src/lib/repl/repl.test.ts`）：按键原样发出、收到的字节原样交给终端、结束的原因和重新开始。
  - 在浏览器里手动跑过（2026-11-25，`operor web` 和加载假 VISA 库的 operord）：快速连打多行不丢键、不乱序；上下键的历史、Ctrl+A 插到行首、Ctrl+U；交互式 `open` 回答序号；颜色；切到别的页面再回来，仪器还开着；`quit` 后说明 REPL 结束，再开一个能重新打开刚才的仪器；浅色和深色模式。
  - 还没有：真正的 Windows 上还没跑过 `operor web`（打开浏览器用 `ShellExecuteW`），只交叉编译过。
- **运行的产物**（已实现）：`file_path` 的占位符（`src/recipe/data_file.zig`）和预编译对未知占位符的诊断（`pipeline_test.zig`）；文件 sink 独占创建、建好缺的目录、不覆盖已有的文件（`sinks.zig`）；运行按 ID 和 recipe 名给数据文件命名，没有 ID 时用准备运行的时间，数据文件已存在或建不了时报 `setup_error`、不动已有的文件，dry run 不写（`src/executor/data_file_test.zig`）；operord 留存编译用的 recipe 和 adapter，磁盘上的文件改了之后 `run.file` 仍返回原文，只能读 `files` 列出的名字，重启后 `run.get` 的 `data_file`、`files` 和 `run.file` 都还在，dry run 也留存但不写数据，数据文件已存在时 `run.start` 返回 `setup_failed`（`src/daemon/run_files_test.zig`）。Vitest：`plan` 的数据文件一行和 `data_file_exists` 的文字（`events.test.ts`），`Data` 的字节和文本（`files.test.ts`）。

  在浏览器里手动跑过（2026-11-25，`operor web` 和加载假 VISA 库的 operord，临时目录）：`submit` 的运行写出 `cross_join_sweep-<ID>.csv`，`[PLAN]` 打印数据文件；文件名固定的 recipe 第二次提交被拒，没有留下记录；运行详情的“Files”一节：复制数据文件的路径；磁盘上的 recipe 改了之后“View”显示的仍是运行当时的内容；“Download”交给浏览器的文件名和字节与原 adapter 相同（下载被截获，没有真的存盘）；dry run 显示没有数据文件；编辑器里写 `{date}` 时实时检查报错，改成 `out/{recipe}-{run}.csv` 运行后 `out/` 自动建好；被拒的运行在编辑器的问题列表里写明原因；浅色和深色模式。
- **内存**（已实现，`src/executor/run_test.zig`）：连续启动、结束 20 个运行，用 `std.testing.allocator` 检查泄漏。
- **Windows**：CI 现在只在 Ubuntu 上跑测试，Windows 只做交叉编译。socket 相关的代码至少要在 Windows 上实际跑一遍，或者给 CI 加一个 Windows 测试任务。
