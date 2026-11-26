# Web UI 的页面

属于 [operord 设计](../daemon.md)。接 [8.3 Web UI](web-ui.md)。

## 8.3.5 流程图

流程图是 recipe 的另一种编辑方式，不是另一种格式：

- **YAML 仍是唯一的来源**。打开 recipe 时把 YAML 解析成流程图，编辑后写回 YAML，operord 照旧执行 YAML。手写的 recipe 能在流程图里打开，流程图做出的 recipe 也能手改。编辑直接改 YAML 的文档树（`yaml` 库的 Document），没动过的部分连注释和顺序都保留。
- **连线表示执行顺序**。仪器的操作有先后（先设电压再测量），这从数据依赖里看不出来，所以流程图画的是控制流，和 recipe 一样：任务依次执行，任务里的步骤依次执行。任务从左到右排，之间有箭头，任务里的步骤从上到下排，这样宽屏上能看到更多；parallel 组里的步骤并排。
- **表达能力和 recipe 相同**。recipe 没有的结构（比如 if/else 分支、任务里的嵌套循环）要先加进 recipe 和执行器，流程图再跟上。

对应关系：

| recipe | 流程图 |
|---|---|
| 任务（`tasks` 的一项） | 一个分组框，标题是 `name`，框上可以设 `while`、`if` 和 `iter: false` |
| `call` 步骤 | 命令节点，如 `psu.set_voltage`。每个参数一个输入，按占位符的类型给出数字框、开关（`bool`）、下拉框（`option`，选项来自 adapter）、文本框或列表；值可以是常量，也可以是变量。命令有 `read` 时节点有一个结果输出，对应 `assign` |
| `compute` 步骤 | 计算节点：表达式和结果变量 |
| `sleep_ms` 步骤 | 等待节点 |
| `parallel` 步骤 | 任务里的并行框，框里的节点之间没有连线，不能嵌套 |
| 步骤的 `if` | 节点上的条件 |
| `teardown` | 最后的"收尾"分组框 |
| `instruments`、`consts`、`vars`、`pipeline`、`stop_when`、`expected_iterations`、`float_precision` | 侧栏里的表单，不画成节点 |

- 左侧的节点库按 recipe 里的仪器列出各自 adapter 的全部命令（`adapters.describe`，8.3.9），拖到图上就生成命令节点；另外有计算、等待、并行和任务。
- 从一个节点的结果拖到另一个节点的参数上，就是让那个参数引用结果变量（`${变量}`）；结果还没有变量时，自动在 `vars` 里声明一个。变量的引用关系（从 `assign` 到 `${变量}`）画成虚线。
- 排版按结构自动完成：任务从左到右，任务里的步骤自上而下，并行框里的节点横向排开，调整顺序靠拖动。不保存节点的位置：recipe 里没有地方放，另存的话，手改 YAML 之后就对不上了。
- 表达式（`compute`、`if`、`while`、`stop_when`）仍然是文本，输入时提示变量名。
- 校验：编辑时把当前内容交给 operord 预编译（`recipe.preview` 的 `source`，8.3.9）。诊断带着任务和步骤的序号（`context`），对应的节点标红。
- 保存之后可以 dry-run 或运行（`run.start`），然后跳到运行详情。运行用的总是磁盘上的文件，这样运行记录里的路径才有意义。

实现（2026-11-24）：

- 页面：`#/recipes?dir=` 选 recipe，也可以在那里新建（先写一个最小的 recipe 再打开）；`#/recipe?path=&adapters=` 编辑。运行列表和运行详情里可以在流程图中打开运行的 recipe，带着它用的 adapter 目录。
- 代码：`web/src/lib/recipe/` 里，`model.ts` 从 YAML 文档读出任务和步骤，`edit.ts` 改文档，`layout.ts` 排版并算出拖放的位置，`editor.svelte.ts` 是编辑器的状态；节点在 `web/src/components/flow/`，节点库和侧栏在 `web/src/components/editor/`。
- adapter 目录：依次试地址里给的、上次给这个 recipe 用的（`localStorage`）、它最近一次运行用的、recipe 旁边的 `adapters`、上一级的 `adapters`、`operor web` 工作目录下的 `adapters`，用第一个 `adapters.describe` 成功的；侧栏里可以改。
- 结果是对象的命令（`read: "{code:int},{message:string}"`）每个字段一个输出。连到参数时声明 `<assign>.<字段>` 这些变量（预编译要求这样，不能声明 `<assign>` 本身），参数引用连的那个字段。
- 输入框在离开时写回；新写的列表写成 `[1, 2]`，变量引用写成 `"${v}"`，空的 `{}`、`[]` 有了第一项后改成块的写法，和手写的一样。改动后 400 ms 交给 operord 检查。
- 参数的文字：流程图和仪器面板把输入的文字读成值、把值写成文字只用 `web/src/lib/args.ts`，所以同样的文字发给仪器的命令一样。按参数声明的类型（`ArgInfo.type`）读：`float` 参数输入 `1` 也是浮点数（整数不按 `precision` 格式化），`int` 只收整数，`bool` 只收 `true`、`false`，不合类型的文字不写回，输入框标红并说明；含 `${` 的是表达式。列表的项没有声明的类型，按 YAML 读：`true`、`1`、`1.0` 或文字，双引号里的是文字，可以有逗号。变量和常量也按 YAML 读。编辑器按值的类型写 YAML（浮点数带小数点，会被读成别的类型的文字加双引号），读回时也分整数和浮点数（`model.ts`），所以输入框显示的文字读回来还是同一个值。`adapters.describe` 的默认值带着类型（5.3），页面不从文字猜。
- 节点库里的项拖进任务，或者双击加到最后一个任务的末尾；拖到任务外面就新建一个任务。选中节点按 Delete 或 Backspace 删除。
- 任务从左到右排成几列，teardown 在最右边，任务之间的箭头连着它们的标题；拖动任务按它的横向位置换顺序。（2026-11-25）
- 变量的连线只画鼠标下和选中的节点的（选中任务或 parallel 组时包括里面的步骤），其他时候参数里写着变量名；画布右上角可以打开“全部连线”，这个选择存在浏览器里。顺序已经由上下排列表示，顺序线画得很淡。（2026-11-25）
- 任务的 `cross_join` 显示在标题上（变量、值的个数和组合数，悬停看所有的值），代替 `while`；流程图里还不能编辑它，要在 YAML 里改。（2026-11-25）
- 画布在用户移动视图之前，大小变化时重新适配流程图。（2026-11-25）
- 任务、teardown 和 parallel 组可以折叠，只剩标题和“几个步骤、几个问题”。折叠状态跟着 YAML 里的节点走，移动或在前面插入步骤后不变；不存进文件，重新打开时都展开。折叠的组里的变量连线不画，拖进去的步骤加在末尾。（2026-11-25）

## 8.3.6 仪器面板和 REPL

面板单独控制一台仪器，相当于它的前面板。选一个 adapter 和资源地址（`resources.list`）打开：

- **会话带 adapter**：`session.open` 带上 adapter（8.3.9），operord 按 adapter 的 `instrument` 设置终止符、超时等。之后用 `session.call` 按命令名收发：参数的格式化和 recipe 里完全一样（`bool_format`、`options`、`precision`、列表的分隔符），响应按 `read` 解析后返回。
- **控件**：没有 `read` 的命令是控件。按参数类型给出数字框、滑块、开关、下拉框或分段按钮、文本框，改动后发送，或者按"发送"。
- **读数**：有 `read` 的命令是读数，可以定时读（间隔由每个读数自己设），也可以手动读。数值的样式可选：指针表盘、数字（可以是七段数码管的样子）、条形、趋势（最近一段时间的小曲线）；`bool` 显示成指示灯，字符串显示成文本。可以设单位、量程和报警区间。带参数的读命令（比如指定通道），参数在读数里固定下来；列表结果的每一项可以单独显示。
- **原始命令**：对应 `operor repl`，用 `session.write`、`read`、`query` 收发 adapter 里没有的命令；不是文本的响应显示成十六进制。
- **布局**：第一次打开时按 adapter 自动生成，控件在前，数值读数用数字样式。改样式、拖动排列之后保存成面板文件 `<adapter 名>.panel.json`，放在 adapter 旁边，同一型号的仪器共用。adapter 里后来加的命令出现在"未放置"列表里。
- **独占**：面板开着就占着仪器（第 7 节），这期间用到它的运行无法开始，冲突信息是 `session N (operor web …)`。面板上标明正在占用，可以随时释放（关闭会话）。仪器被运行占用时面板打不开，并提示是哪个运行。
- **独立连接**：每个面板用自己的 WebSocket，也就是自己到 operord 的连接。VISA 的读写会阻塞同一连接上后面的请求（第 11 节），这样一台慢仪器不会拖住页面的其他部分。一个面板同时只有一个请求在途，定时读按顺序排队。

实现（2026-11-24）：

- 页面：`#/instruments?adapters=` 选 adapter 和地址（`resources.list` 找到的，或者手填）；`#/panel?adapters=&adapter=&resource=` 是面板，离开页面时关闭连接，operord 随之关闭会话。连接断了再连上时，没被释放的面板重新打开会话。
- 代码：`web/src/lib/panel/` 里，`layout.ts` 是面板文件和按 adapter 生成的布局，`values.ts` 把输入转成 `session.call` 的参数（经 `../args.ts`，和流程图一样）、把读回的值转成显示的数字和文字，`panel.svelte.ts` 是面板的状态（连接、会话、请求队列、定时读）；部件在 `web/src/components/panel/`。
- 面板文件存样式、单位、量程、报警、小数位、定时读的间隔、读命令的固定参数和控件的输入方式，不存控件里填的值：控件每次从 adapter 的默认值开始，操作仪器不会改动布局。读文件时缺的字段取默认值，认不出的部件略过；值或参数的类型不允许的样式和输入方式（包括认不出的）换成这个类型的默认值，比如 `bool` 读数是指示灯。每种类型允许哪些、默认哪个只写在 `layout.ts` 的 `stylesFor` 和 `inputsFor` 里（排第一的是默认），布局编辑也用它们。
- 按 adapter 生成的布局里读数不定时读（读数多时会占满仪器）；打开定时读时默认每秒一次。用户的操作（控件、手动读、原始命令）排在定时读前面。
- 数值的样式：数字、七段数码管（SVG）、指针表盘（ECharts）、条形、趋势（最近 120 个值的 SVG 小曲线）、指示灯、文本。超出报警区间的数值变红，表盘上报警区间以外的刻度是红色。
- 编辑布局时可以拖动部件，或者用左右按钮移动；移除的命令进"未放置"列表，可以再加回来。
- 试用：`zig build fake-visa` 编出假的 VISA 库，给 `operord --visa-lib`，名字带 FAKE 的资源是一台记得自己设定值的 SCPI 仪器（`src/visa/fake.zig`），用 `test-data/adapters/fake_psu.yaml` 打开 `TCPIP0::FAKE-PSU::INSTR`。

REPL 页面（`#/repl`）是 `operor repl`，放在页面上的终端里：命令、行编辑（左右键、Home/End、Ctrl+A/E/U/K/L）和上下键的历史都和终端里一样。

- **网关运行 REPL**：页面的终端（xterm.js）把按键原样发进 WebSocket `/repl`，网关用 `operor repl` 的代码运行 REPL：`LineEditor` 从这些按键编辑每一行（和终端一样，只是不用切换终端的模式），`RemoteBackend` 让 operord 打开仪器。会话属于网关为这个 WebSocket 连的那条连接，所以 `quit`、刷新或关掉页面时随之关闭。不在页面上另写一个行编辑器：提前输入、粘贴多行和 Ctrl 快捷键因此和终端里完全一样。
- **输出**：REPL 每次 flush（等下一行之前，处理完一批按键之后），网关把这之间打印的内容用一条二进制消息发回，由 xterm.js 解码和显示：仪器的回答可能不是 UTF-8，文本消息装不下。REPL 的行只以 `\n` 结尾，终端按 `convertEol` 换行。
- 页面只有一个 REPL：切到别的页面时它还在，打开的仪器也一直占着，和面板一样，冲突信息是 `session N (operor web REPL …)`。REPL 结束（`quit`、空行上的 Ctrl+D，或者连接断了）后页面说明原因，可以再开一个。历史和 `operor repl` 一样只在这个 REPL 里，不存。
- 代码：`src/web/Gateway/repl.zig` 是网关这边；页面在 `web/src/lib/repl/`，`session.svelte.ts` 在终端和 WebSocket 之间传递，`terminal.ts` 是终端和它的配色。（2026-11-25）

## 8.3.7 运行

- **运行列表**：由 `runs.subscribe`（8.3.9）维持，命令行提交的运行也会出现。显示 ID、recipe、状态、开始和结束时间、是否 dry-run；可以停止、删除，可以在流程图里打开它的 recipe。
- **运行详情**：先 `run.get`，再 `run.subscribe`（`frames: true`）。事件按顺序列出，警告和错误用颜色区分；`live` 事件单独显示，只保留最新值。断线重连后用 `from_seq` 接着订阅，不重复也不遗漏（5.4）。
- **曲线**：画 `run.frames` 推送的帧，列名来自 `run.get` 的 `columns`。横轴默认是帧的序号，也可以选某一列；纵轴可以选几列；值按数字解析，不是数字的地方断开。帧不回放（5.4），所以只能画出打开页面之后收到的帧，加上 `run.get` 的最新一帧；每条曲线只保留最近的 50,000 帧（`web/src/lib/frames.ts`）。页面打开时运行已经结束的，不画只有一个点的图，而是说明数据在哪个文件里（`run.get` 的 `data_file`；dry run 不写数据文件）。
- **文件**：`run.get` 的 `data_file` 和 `files`。数据文件的路径可以复制；recipe 和 adapter 是运行当时编译的那一份（5.4），用 `run.file` 取回，可以在页面里查看，也可以下载（`Blob`）。取回的内容按文件名缓存在页面里，只取一次（`src/lib/files.ts`）。在有这两个字段之前记录的运行没有这一节。
- **状态栏**：和网关的连接状态，operord 的版本和 pid（`daemon.status`）。

事件的文字：措辞只有一份，`operor run` 和页面共用。诊断消息在 `src/diagnostic_messages.zon`，其他事件的每一行在 `src/run_messages.zon`，仪器错误的说明在 `InstrumentSession.error_descriptions`；网关把这三张表放进 `/api/info`，页面把 `{[variable]s}` 这样的占位符换成事件里的字段。缓冲区占用的百分比和 teardown 的时限也写在事件里，旧记录里没有的由 operord 读回时补上（5.4），页面不用自己算，也不用补；失败的运行没有错误名时，和 `operor attach` 一样用 `run_failed_unknown` 那一行。页面的渲染代码只挑选用哪一行，对事件的每个类型和 `kind` 做穷尽的 switch，类型来自生成的协议类型（8.3.8），新增事件时少写一种，TypeScript 就编译不过。诊断那一行的拼法（位置、上下文、源码片段的先后）在 `diagnostic.write` 和页面里各写了一份。

## 8.3.8 前端

流程图和表盘都要用组件框架，前端也就有了一定规模，所以用常规的做法：组件框架、TypeScript 和构建工具。

- Svelte 5 加 TypeScript，用 Vite 构建成单页应用，不用 SvelteKit。代码在仓库根目录的 `web/`，是一个 npm 项目，依赖的版本由 `package-lock.json` 固定。
- 库：
  - 流程图：Svelte Flow（`@xyflow/svelte`），xyflow 团队维护，MIT 许可。画布角上默认有它的署名链接，保留。
  - YAML：`yaml`，能在保留注释的情况下修改文档。
  - 曲线：uPlot。
  - 指针表盘：ECharts 的 gauge，只打包 gauge 和 canvas 渲染的部分。
  - 终端：xterm.js（`@xterm/xterm`，加上按容器调整大小的 `@xterm/addon-fit`），MIT 许可，VS Code 的终端也用它。
  - 页面的脚本因此约 1.2 MB（gzip 后 370 KB），大部分是表盘和终端，Vite 的分块大小警告调到 1400 KB。
- 构建：`zig build` 调用 `npm ci` 和 `npm run build`，把产物（`index.html`、`assets/index.js`、`assets/index.css`，文件名固定，不拆分代码）用 `@embedFile` 编进 `operor`。`npm ci` 只在 `package-lock.json` 变了时重跑；Vite 的那一步把 `web/src` 下的每个文件和各个配置文件登记为输入，因为构建系统只按路径、不按内容缓存目录参数。`-Dweb=false` 时跳过，`operor web` 会说明这个版本没有页面。`zig build test` 用的是不带页面的版本，不需要 Node；CI 和发布构建要装 Node。
- 开发：`operor web --port 7070 --no-browser` 加上 `web/` 里的 `npm run dev`。Vite 的开发服务器把 `/api`、`/rpc` 和 `/repl` 转给 `operor web`，并把 WebSocket 的 `Origin` 改成 `operor web` 自己的，所以鉴权照常生效。
- 协议类型：`zig build` 用 comptime 反射从 `src/protocol/` 生成 TypeScript 类型（JSON 的形状按 serde 的规则，`src/web/protocol_ts.zig`），写进 `web/src/lib/protocol.gen.ts` 并提交，不手写。协议改了而前端没跟上，前端就编译不过；CI 检查提交的文件是最新的。
- 支持近几年的 Chromium、Firefox 和 Safari，深色模式跟随系统。

## 8.3.9 协议补充

`runs.subscribe`、协议版本 2、`adapters.describe`、`recipe.preview` 的 `source`、`session.open` 的 adapter 和 `session.call` 都已实现，见 5.3。

- `session.call` 和运行共用代码。预编译的命令（`PrecompiledCommand`，由 `compileCommand` 生成，`adapters.describe` 也用它）不再属于某台仪器：运行的步骤自己记着发给哪台（`Step.InstrumentCall.target`），会话发给自己的。参数用 `compileStepArgs` 检查：会话没有变量，所以只能是常量，诊断和 recipe 的一样。响应由 `src/executor/response.zig` 的 `parse` 解析成值，运行再存进变量（`step.zig` 的 `storeResponse`），会话把值交给客户端。
- 协议版本已经升到 2（随 `runs.subscribe` 一起）。旧的 operord 会把新请求理解错，比如不认识 `source` 时预览的是磁盘上的旧文件，所以不能只靠 `method_not_found`；旧的 operord 还在运行时 `hello` 失败，按第 11 节"版本不一致"的办法提示先 `operor daemon stop`。版本 2 包括第 5 步的全部改动。

## 8.3.10 第一版不做

- 远程访问（第 10 节第 6 步）。
- 自由摆放流程图的节点（8.3.5）。
- 表达式的图形化编辑：表达式仍然写成文本。
- 面板显示运行中的数据：运行占着仪器时面板读不了它。以后可以让表盘显示运行的帧和 `live` 值。
- 曲线的历史数据（第 11 节）。
- 托盘图标和系统通知。以后要独立窗口时，可以用系统的 WebView 把页面包起来，页面不用改；Windows 上要用 WebView2，它在 LTSC 上是否预装还要确认。
