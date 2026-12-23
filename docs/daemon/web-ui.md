# 8.3 Web UI

属于 [operord 设计](../daemon.md)。页面的设计接着在 [Web UI 的页面](web-ui-pages.md) 里。

状态：已实现（2026-11-23 到 2026-11-25，分四次合并）。

图形界面做成浏览器里的页面，不用原生 GUI（dvui 或 Native SDK）。原因：

- 协议本来就是 JSON，浏览器能直接用。
- `api_port` 的用户已经在用浏览器看数据，而且是从别的机器看（8.2）。以后开放远程访问时（第 10 节第 6 步），页面不用改，手机上也能看。
- 流程图编辑器、表盘、曲线和表格都有成熟的前端库；中日文的字体和输入法、复制粘贴、高 DPI 也由浏览器负责。
- 不引入 GUI 库，整个仓库的 Zig 版本不受它牵制。

代价是本机也要鉴权（8.3.2），浏览器拿不到文件路径、也不能读写文件（8.3.4），前端是一个要用 Node 构建的 Svelte 项目（8.3.8）。

页面有五部分：

- **流程图**（8.3.5）：用节点和连线编辑 recipe，可以代替手写 YAML。命令节点由 adapter 声明的命令生成。
- **仪器面板**（8.3.6）：单独控制一台仪器。控件和读数由 adapter 的命令生成，读数可以选指针、数字等样式。
- **REPL**（8.3.6）：`operor repl`，在页面上的终端里。
- **运行**（8.3.7）：运行列表（含归档标签）和运行详情（事件、实时值、历史/实时曲线、结果表、快照文件与打包下载），流程图提交的运行也在这里看。
- **设置**（`#/settings`）：表单与原始 TOML 双模式编辑 `config.toml`（多用户模式下仅管理员可见）。

## 8.3.1 结构

```text
浏览器 ── HTTP + WebSocket（127.0.0.1）── operor web ── Unix socket + JSON-RPC ── operord
```

- 网关是 `operor` 的子命令 `operor web`，在前台运行，和 `operor attach` 一样只是 operord 的客户端。HTTP 不放进 operord：operord 的入口仍然只有 0700 目录里的 Unix socket（5.1），网关崩溃或被关掉也不影响运行。
- 不另做可执行文件：网关要用的东西 CLI 都有，包括连接 operord（Windows 上顺便启动它）、`protocol` 模块和 Ctrl-C 处理。代价是要开着一个终端，关掉终端页面就断开（运行不受影响），每次启动的端口和 token 都不同。以后要让页面一直可用（比如远程访问），可以让服务管理器像启动 operord 一样启动 `operor web`，那时再改成固定端口，并把 token 存在磁盘上。
- 每个 WebSocket 连接对应网关到 operord 的一条连接。一条 WebSocket 文本消息就是一条 JSON-RPC 消息（socket 上的一行），网关两个方向转发；`hello`、订阅和会话都由页面发起，`hello` 用的协议版本由网关告诉页面（`/api/info`）。转发客户端发出的 `hello` 时，网关剥离浏览器自带的 `user`/`role` 并覆写为网关鉴权后的身份（`src/web/Gateway/bridge.zig`），防止浏览器冒充他人或提权。第 4 步的规则原样适用：关掉标签页，它打开的会话就被关闭。
- `/repl` 的 WebSocket 不转发：网关在这条连接上运行 `operor repl` 的 REPL，页面只是它的终端（8.3.6）。
- 除了转发和 REPL，网关只做浏览器做不了的文件操作：列目录，读写 recipe 和面板文件（8.3.4）。编译 recipe、解析 adapter、和仪器收发都在 operord 里，经协议完成（8.3.9）。
- 只监听 `127.0.0.1`，远程访问以后再做。
- HTTP 和 WebSocket 用 std 的 `std.http.Server`（`src/api/server.zig` 也在用），任务模型和 operord 一样，是 `std.Io` 的 concurrent 和 Group。std 的 `readSmallMessage` 不接受分片的消息，而 RFC 6455 允许分片，所以网关自己读帧：拼接分片、回应 ping、处理关闭。单条消息最长 `rpc.max_message_len`，超出时以 1009 关闭。
- 浏览器读得慢时，网关写 WebSocket 会阻塞，也就不再读 operord 的 socket。operord 那边和对待别的慢客户端一样：事件落后但不丢，帧会丢并计入 `dropped`（5.4）。

## 8.3.2 鉴权

本机的 TCP 端口谁都能连：同一台电脑上的其他用户（实验室电脑常常多人共用），还有浏览器里打开的任何网页（WebSocket 不受同源策略限制，还可能借 DNS rebinding）。这个页面能给仪器发命令、能写文件，所以：

- 零配置默认模式：每次启动生成一个随机 token（32 字节），身份为当前 OS 用户（`admin`）。打开的地址是 `http://127.0.0.1:<端口>/#token=<token>`：token 在 `#` 后面，浏览器不会把它发给任何服务器。页面把它存进 `localStorage`（按源隔离，源包括端口），然后从地址栏去掉。
- 多用户配置模式（见 [Settings](../config.md#multi-user-web-access)）：可在 `config.toml` 中配置 `[[web.users]]`（为每位用户指定独立的 bearer token、用户名与 `user`/`admin` 角色）或 `web.trusted_user_header`（信任反向代理注入的已鉴权用户名头，此时页面无需 `#token=` 即可访问）。网关在 `/rpc` 和 `/repl` 握手后将已鉴权身份传给 `operord`。
- 不用 cookie。cookie 不按端口隔离（RFC 6265 第 8.5 节），同一台电脑上别人开在其他端口的服务也会收到它。
- `/api/*` 要求 `Authorization: Bearer <token>`，WebSocket 握手要求 `?token=<token>`，用常数时间比较。别的网页的脚本跨源请求时带不了 `Authorization` 头（要先预检，网关不响应预检），也读不到这个源的 `localStorage`。网关的日志里不出现 token。
- 每个请求都检查 `Host` 是 `127.0.0.1:<端口>` 或 `localhost:<端口>`，挡住 DNS rebinding；WebSocket 握手还检查 `Origin` 是 `http://` 加上同一个 `Host`。
- 页面、脚本和样式不要求 token：它们和源代码一样，不含任何数据。
- 打开浏览器时，带 token 的地址不出现在命令行上，因为其他用户用 `ps` 能看到。网关在运行时目录（0700）里写一个跳转到这个地址的 HTML 文件，打开这个文件，退出时删掉；Jupyter 的 `use_redirect_file` 也是这样做的。终端里照常打印完整地址，方便复制。
- 响应带 `Content-Security-Policy`，只允许本源的脚本，网络连接只允许这个网关：CSP Level 3 的 `'self'` 也匹配同主机、同端口的 WebSocket（http 页面的 `ws:`，https 页面的 `wss:`），所以策略是固定的，不含 `Host`，经反向代理时也一样。WebAssembly 编译另需 `'wasm-unsafe-eval'`；ghostty-web 从 `data:` URL 取内嵌的 WASM，因此 `connect-src` 也允许 `data:`。仪器或 recipe 里的文字一律当作文本插入页面。

## 8.3.3 `operor web`

`operor web [--port <n>] [--no-browser]`

- 先像 `operor ps` 一样连一次 operord：Windows 上 operord 没运行就启动它；Linux、macOS 上没运行就说明怎样让服务管理器启动它（6.2），然后退出。之后每个 WebSocket 各自连接 operord，所以 operord 空闲退出后再被按需拉起也不影响网关。
- 默认由系统挑一个空闲端口，`--port` 指定端口。
- 打印地址，然后用默认浏览器打开（macOS 用 `open`，Linux 用 `xdg-open`，Windows 用 `ShellExecuteW`）。加 `--no-browser` 时只打印。
- 按 Ctrl-C 结束：不再接受连接，关闭所有 WebSocket（operord 随之关闭它们的会话），删掉跳转文件，以 0 退出。

## 8.3.4 HTTP 接口

| 路径 | 要求 token | 内容 |
|---|---|---|
| `GET /`、`GET /assets/…` | 否 | 页面、脚本和样式，编进 `operor` 可执行文件 |
| `GET /api/info` | 是 | 程序名（`exe_name`、`daemon_exe_name`）、operor 的版本、协议版本、页面 `hello` 用的客户端名（`client_name`）、版本不一致的提示语（`version_mismatch`）、`operor web` 的工作目录（配置了 `recipe_dir` 时用它）、配置的默认 `adapter_dir`（可选）、面板文件名的后缀（`panel_suffix`，页面用它给面板文件起名），以及各种消息的措辞和行级别（`message_levels`、`diagnostic_levels`，8.3.7） |
| `GET /api/files?dir=<绝对路径>` | 是 | 目录里的子目录和能读写的文件，目录在前，各自按名字排序，不含隐藏的；每项的 `kind` 是 `recipe` 或 `panel`，目录为 null，页面按它挑出 recipe；加上上一级目录（`parent`，根目录时为 null） |
| `GET /api/file?path=<绝对路径>` | 是 | 读一个 recipe 或面板文件，最大 1 MiB |
| `PUT /api/file?path=<绝对路径>` | 是 | 写一个文件：先写临时文件再替换，不会留下写了一半的文件；替换的文件保留原来的权限 |
| `GET /api/run-archive?run=<id>` | 是 | 打包下载已结束运行的全部资料（`run.json`、`events.jsonl`、纯文本 `log.txt`、编译快照 `recipe/` 与 `adapters/`，以及启用的 run.sqlite 和 CSV。仅启用 SQLite 时自动导出 CSV）为 `<id>.zip` |
| `GET /api/settings` | 是 | 读取当前 `config.toml`（路径、原始 TOML 与解析后的配置，多用户模式下仅管理员可访问） |
| `PUT /api/settings` | 是 | 校验并原子写入 `config.toml`（支持结构化配置或原始 TOML，多用户模式下仅管理员可访问） |
| `GET /rpc?token=<token>` | 是 | WebSocket，转发给 operord |
| `GET /repl?token=<token>` | 是 | WebSocket，网关运行的 REPL（8.3.6）：页面发终端的按键，网关发回 REPL 画的内容 |

上述 HTTP 和 WebSocket 的路径、查询参数、token 格式（长度、`#token=`、`Bearer `）以及 `/api/info`、`/api/files`、`/api/settings` 的 JSON 结构统一定义在 `src/web/api.zig`，由 `src/web/gateway_ts.zig` 生成 `web/src/lib/gateway.gen.ts`（8.3.8），网关用 `serde` 序列化，页面直接引用生成出来的类型和常量。

浏览器的文件选择框只给文件内容、不给路径，也不能写回文件，而 `run.start` 要的是绝对路径（5.5），所以文件由网关读写。能读写的只有 YAML 的 recipe 和面板文件，token 泄露时也读不到用户的其他文件。哪个文件是哪种只在 `src/web/Gateway/files.zig` 的 `kind` 判断：recipe 按 operor 读 recipe 时的规则认 YAML（`doc_parse.detectFormat`：后缀 `.yaml`，不分大小写，`.yml` 它不认）；`operor run` 也能跑 TOML 的 recipe，但编辑器只写 YAML，所以页面不列也不读写它们；面板文件以 `.panel.json` 结尾。列表、读写、拒绝时的 403 文字和 `/api/info` 的后缀都从这里来。路径要做百分号编码。第一版只在本机用，能读写的文件和用户自己的权限一样；开放远程访问时再限制在某个根目录下。
