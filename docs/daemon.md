# operord 设计

状态：第 1 到 5 步已实现：第 1 到 4 步（2026-11-19），第 5 步（Web UI，8.3）的 `operor web` 和运行页面（2026-11-23）、流程图和仪器面板（2026-11-24）、REPL 页面（2026-11-25）。原来的第 2 节记录改造前的代码，已经删除，需要时看 git 历史；后面各节保持原来的编号，以免引用失效。

operord 是 operor 的 daemon（常驻后台进程），是一个单独的可执行文件。`operor` 命令行和 Web UI（经由 `operor web`）都是它的客户端。

## 目录

各节分在 `docs/daemon/` 下的文件里，编号不变：

- [概述](daemon/overview.md)：1. 背景，3. 总体结构，10. 实施顺序
- [core 改造](daemon/core.md)：4.1 Run 句柄到 4.6 内存
- [通信协议](daemon/protocol.md)：5.1 传输与目录到 5.5 路径
- [operord 进程](daemon/process.md)：6.1 启动与单实例到 6.6 构建与发布
- [仪器管理](daemon/instruments.md)：7
- [客户端](daemon/clients.md)：8.1 operor 命令行，8.2 `api_port` 服务
- [Web UI](daemon/web-ui.md)：8.3，8.3.1 结构到 8.3.4 HTTP 接口
- [Web UI 的页面](daemon/web-ui-pages.md)：8.3.5 流程图到 8.3.10 第一版不做
- [测试](daemon/testing.md)：9
- [风险与待定事项](daemon/risks.md)：11
