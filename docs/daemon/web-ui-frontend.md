# Web UI 的前端

属于 [operord 设计](../daemon.md)。接 [Web UI 的页面](web-ui-pages.md)。

## 8.3.8 前端

流程图和表盘都要用组件框架，前端也就有了一定规模，所以用常规的做法：组件框架、TypeScript 和构建工具。

- Svelte 5 加 TypeScript，用 Vite 构建成单页应用，不用 SvelteKit。代码在仓库根目录的 `web/`，是一个 npm 项目，依赖的版本由 `package-lock.json` 固定。
- 库：
  - 界面与样式：Tailwind CSS v4（`@tailwindcss/vite`）、`shadcn-svelte`（`nova` 样式，`bits-ui` 原语，组件源码在 `web/src/lib/components/ui/`）和 `@lucide/svelte` 图标；主题变量在 `web/src/app.css`，深色模式通过 `mode-watcher` 切换 `.dark` class（默认跟随系统，也可手动切换）。
  - 流程图：Svelte Flow（`@xyflow/svelte`），xyflow 团队维护，MIT 许可。画布角上默认有它的署名链接，保留。
  - YAML：`yaml`，能在保留注释的情况下修改文档。
  - 曲线：uPlot。
  - 指针表盘：ECharts 的 gauge，只打包 gauge 和 canvas 渲染的部分。
  - 终端：ghostty-web（`ghostty-web`，自带 `FitAddon` 和编译成 WASM 的 Ghostty VT 解析器），MIT 许可。0.4.0 有两处限制决定了页面的写法：
    - 终端打开时的配色写进 WASM，每个格子（包括空格子）都按当时的配色存成 RGB，之后换 `theme` 或者用 OSC 4/10/11 都改不了。页面在浅色和深色之间切换时（跟随 `mode-watcher` 的 `mode.current`，和曲线、表盘一样），`terminal.ts` 用新配色另开一个终端，把 REPL 画过的内容（最后至多 2 MiB，从一行的开头算起）再画一遍。
    - `write` 写空内容会抛 `RangeError`（WASM 分配 0 字节时返回 -1），所以页面不写空内容；`write` 当场画完，回调则要等下一帧。
  - 页面的脚本因此约 2.4 MB（gzip 后 ~720 KB），大部分是表盘、终端（含 WASM）、语法高亮引擎和无障碍组件原语，Vite 的分块大小警告调到 2600 KB。
- 构建：`zig build` 调用 `npm ci` 和 `npm run build`，把产物（`index.html`、`assets/index.js`、`assets/index.css`，文件名固定，不拆分代码）用 `@embedFile` 编进 `operor`。`npm ci` 只在 `package-lock.json` 变了时重跑；Vite 的那一步把 `web/src` 下的每个文件和各个配置文件登记为输入，因为构建系统只按路径、不按内容缓存目录参数。`-Dweb=false` 时跳过，`operor web` 会说明这个版本没有页面。`zig build test` 用的是不带页面的版本，不需要 Node；CI 和发布构建要装 Node。
- 开发：`operor web --port 7070 --no-browser` 加上 `web/` 里的 `npm run dev`。Vite 的开发服务器把 `/api`、`/rpc` 和 `/repl` 转给 `operor web`，并把 WebSocket 的 `Origin` 改成 `operor web` 自己的，所以鉴权照常生效。
- 生成的类型和常量：`zig build`（或 `zig build web-types`）用 comptime 反射（共用的 `src/web/ts_emit.zig`，JSON 形状按 serde 的规则）生成两份 TypeScript 并提交，不手写：`src/web/protocol_ts.zig` 从 `src/protocol/` 生成 `web/src/lib/protocol.gen.ts`；`src/web/gateway_ts.zig` 从 `src/web/api.zig`、`src/messages.zig` 和 `build_options` 生成 `web/src/lib/gateway.gen.ts`（网关路径、查询参数、token 规则、程序名、措辞键名联合类型、行级别和 `/api/info`、`/api/files` 的类型）。协议或网关接口改了而前端没跟上，前端就编译不过；CI 检查两份提交的文件都是最新的。
- 支持近几年的 Chromium、Firefox 和 Safari，至少 Chrome 97、Firefox 102、Safari 16：网关的 CSP 要用 `'wasm-unsafe-eval'`，并靠 `'self'` 放行连回网关的 WebSocket（8.3.2），Safari 15 及更早的版本两样都不支持。深色模式跟随系统。

## 8.3.9 协议补充

`runs.subscribe`、协议版本 2、`adapters.describe`、`recipe.preview` 的 `source`、`session.open` 的 adapter 和 `session.call` 都已实现，见 5.3。

- `session.call` 和运行共用代码。预编译的命令（`PrecompiledCommand`，由 `compileCommand` 生成，`adapters.describe` 也用它）不再属于某台仪器：运行的步骤自己记着发给哪台（`Step.InstrumentCall.target`），会话发给自己的。参数用 `compileStepArgs` 检查：会话没有变量，所以只能是常量，诊断和 recipe 的一样。响应由 `src/executor/response.zig` 的 `parse` 解析成值，运行再存进变量（`step.zig` 的 `storeResponse`），会话把值交给客户端。
- 协议版本已经升到 2（随 `runs.subscribe` 一起）。旧的 operord 会把新请求理解错，比如不认识 `source` 时预览的是磁盘上的旧文件，所以不能只靠 `method_not_found`；旧的 operord 还在运行时 `hello` 失败，按第 11 节"版本不一致"的办法提示先 `operor daemon stop`。版本 2 包括第 5 步的全部改动。

## 8.3.10 第一版不做

- 远程访问（第 10 节第 6 步）。
- 自由摆放流程图的节点（8.3.5）。
- 表达式的图形化编辑：表达式仍然写成文本。
- 面板显示运行中的数据：运行占着仪器时面板读不了它。以后可以让表盘显示运行的帧和 `live` 值。
- 托盘图标和系统通知。以后要独立窗口时，可以用系统的 WebView 把页面包起来，页面不用改；Windows 上要用 WebView2，它在 LTSC 上是否预装还要确认。
